-- Liveggage Agent System - Database Initialization
-- PostgreSQL 16

-- Enable UUID extension
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Actions table
CREATE TABLE IF NOT EXISTS actions (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    action_type VARCHAR(100) NOT NULL,
    action_data JSONB NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'pending',
    target_system VARCHAR(100) NOT NULL,
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    temporal_workflow_id VARCHAR(255),
    temporal_run_id VARCHAR(255),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    completed_at TIMESTAMP WITH TIME ZONE,
    error_message TEXT,
    metadata JSONB
);

-- Indexes for actions table
CREATE INDEX IF NOT EXISTS idx_actions_status ON actions(status);
CREATE INDEX IF NOT EXISTS idx_actions_workflow_id ON actions(temporal_workflow_id);
CREATE INDEX IF NOT EXISTS idx_actions_created_at ON actions(created_at);
CREATE INDEX IF NOT EXISTS idx_actions_idempotency_key ON actions(idempotency_key);
CREATE INDEX IF NOT EXISTS idx_actions_target_system ON actions(target_system);
CREATE INDEX IF NOT EXISTS idx_actions_action_type ON actions(action_type);

-- Workflow executions table (for tracking Temporal workflows)
CREATE TABLE IF NOT EXISTS workflow_executions (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    workflow_id VARCHAR(255) NOT NULL,
    run_id VARCHAR(255) NOT NULL,
    workflow_type VARCHAR(100) NOT NULL,
    action_id UUID REFERENCES actions(id),
    status VARCHAR(50) NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    completed_at TIMESTAMP WITH TIME ZONE,
    result JSONB,
    error TEXT,
    UNIQUE(workflow_id, run_id)
);

-- Indexes for workflow_executions table
CREATE INDEX IF NOT EXISTS idx_workflow_executions_workflow_id ON workflow_executions(workflow_id);
CREATE INDEX IF NOT EXISTS idx_workflow_executions_action_id ON workflow_executions(action_id);
CREATE INDEX IF NOT EXISTS idx_workflow_executions_status ON workflow_executions(status);

-- Action execution log table (for audit trail)
CREATE TABLE IF NOT EXISTS action_execution_log (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    action_id UUID REFERENCES actions(id) ON DELETE CASCADE,
    agent_name VARCHAR(100) NOT NULL,
    adapter_name VARCHAR(100) NOT NULL,
    execution_time_ms INTEGER,
    http_status INTEGER,
    request_payload JSONB,
    response_payload JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Indexes for action_execution_log table
CREATE INDEX IF NOT EXISTS idx_execution_log_action_id ON action_execution_log(action_id);
CREATE INDEX IF NOT EXISTS idx_execution_log_agent_name ON action_execution_log(agent_name);
CREATE INDEX IF NOT EXISTS idx_execution_log_created_at ON action_execution_log(created_at);

-- Function to update updated_at timestamp
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Trigger to automatically update updated_at
CREATE TRIGGER update_actions_updated_at
    BEFORE UPDATE ON actions
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Create views for monitoring
CREATE OR REPLACE VIEW action_status_summary AS
SELECT
    status,
    COUNT(*) as count,
    COUNT(*) FILTER (WHERE created_at > NOW() - INTERVAL '1 hour') as last_hour,
    COUNT(*) FILTER (WHERE created_at > NOW() - INTERVAL '1 day') as last_day
FROM actions
GROUP BY status;

CREATE OR REPLACE VIEW agent_performance AS
SELECT
    agent_name,
    COUNT(*) as total_executions,
    AVG(execution_time_ms) as avg_execution_time_ms,
    COUNT(*) FILTER (WHERE http_status >= 200 AND http_status < 300) as successful,
    COUNT(*) FILTER (WHERE http_status >= 400) as failed
FROM action_execution_log
WHERE created_at > NOW() - INTERVAL '24 hours'
GROUP BY agent_name;

-- Insert sample action types for reference
COMMENT ON TABLE actions IS 'Main table for storing action requests and their processing status';
COMMENT ON TABLE workflow_executions IS 'Tracks Temporal workflow executions linked to actions';
COMMENT ON TABLE action_execution_log IS 'Audit log of all action executions by specialized agents';

-- Grant permissions (for development)
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO admin;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO admin;
