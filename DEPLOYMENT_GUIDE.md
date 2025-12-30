# Deployment Guide - Liveggage Agent System

**Last Updated:** December 19, 2025

---

## Quick Start

### Prerequisites
- Docker 24.0+ and Docker Compose 2.20+
- At least 8GB RAM available
- OpenAI API key for AI agents

### 1. Clone & Setup
```bash
git clone <repository-url>
cd livegageagentsystem

# Copy environment file
cp .env.example .env

# Edit .env and add your API keys
nano .env
```

### 2. Start Infrastructure + Core Services
```bash
# Start only core services (without optional agents)
docker-compose up -d

# Services started:
# - Kafka (KRaft mode, no Zookeeper)
# - PostgreSQL
# - Temporal Server
# - Temporal UI
# - Publisher Service
# - Consumer Service
# - Temporal Workers
# - Supervisor Agent (AI)
# - Letter Agent (AI)
# - Prometheus
# - Grafana
```

### 3. Start All Services (including optional agents)
```bash
# Start all services including email, sms, notification agents
docker-compose --profile full up -d
```

### 4. Verify Services
```bash
# Check all containers
docker-compose ps

# Check logs
docker-compose logs -f supervisor-agent
docker-compose logs -f letter-agent

# Health checks
curl http://localhost:8001/health  # Supervisor
curl http://localhost:8002/health  # Letter Agent
```

---

## Service Ports

| Service | Port | Purpose |
|---------|------|---------|
| **Infrastructure** |
| Kafka | 9092 | Kafka broker |
| Schema Registry | 8081 | Avro schema registry |
| PostgreSQL | 5432 | Application database |
| Temporal gRPC | 7233 | Temporal server |
| Temporal UI | 8080 | Workflow monitoring |
| **Backend Services** |
| Publisher | 8100 | Kafka publisher API |
| **AI Agents** |
| Supervisor Agent | 8001 | Routing orchestrator |
| Letter Agent | 8002 | Letter sending (Lob) |
| Email Agent | 8003 | Email sending (SendGrid) |
| SMS Agent | 8004 | SMS sending (Twilio) |
| Notification Agent | 8005 | Push notifications (FCM) |
| **Monitoring** |
| Prometheus | 9090 | Metrics collection |
| Grafana | 3000 | Dashboards |

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                   INFRASTRUCTURE LAYER                       │
├─────────────────────────────────────────────────────────────┤
│  Kafka 7.8.0 (KRaft)  │  PostgreSQL 17.7  │  Temporal 1.26.2│
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────┐
│                    BACKEND SERVICES                          │
├─────────────────────────────────────────────────────────────┤
│  Publisher → Consumer → Temporal Workers                     │
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────┐
│                     AI AGENTS LAYER                          │
│                (LangChain 1.2.0 + LangGraph 1.0.5)          │
├─────────────────────────────────────────────────────────────┤
│  Supervisor → [Letter | Email | SMS | Notification] Agents  │
└─────────────────────────────────────────────────────────────┘
```

---

## Data Flow

```
1. API Request
   ↓
2. Publisher Service (FastAPI)
   ↓
3. Kafka Topic (actions.pending)
   ↓
4. Consumer Service
   ├─ Store in PostgreSQL
   └─ Trigger Temporal Workflow
      ↓
5. Temporal Workflow
   ├─ route_to_supervisor activity
   │  ↓
   │  Supervisor Agent (LangChain)
   │  ├─ Rule-based routing (< 1ms)
   │  └─ LLM fallback (GPT-4o-mini)
   │     ↓
   │     Returns: agent_name + agent_url
   ├─ execute_action activity
   │  ↓
   │  Specialized Agent (LangChain)
   │  ├─ Input validation (LLM)
   │  ├─ External API call (Lob/SendGrid/Twilio/FCM)
   │  └─ Return result
   └─ update_action_status activity
      ↓
6. Action Complete ✅
```

---

## Environment Variables

### Required

```bash
# OpenAI API (All AI agents)
OPENAI_API_KEY=sk-proj-xxxxx

# At least one integration API key
LOB_API_KEY=live_xxxxx              # For letter agent
SENDGRID_API_KEY=SG.xxxxx           # For email agent
TWILIO_ACCOUNT_SID=ACxxxxx          # For SMS agent
TWILIO_AUTH_TOKEN=xxxxx             # For SMS agent
FCM_CREDENTIALS_JSON=/path/to/file  # For notification agent
```

### Optional

```bash
# Logging
LOG_LEVEL=INFO  # DEBUG, INFO, WARNING, ERROR

# Environment
ENVIRONMENT=development  # development, staging, production
```

---

## Testing the System

### 1. Publish a Test Action

```bash
curl -X POST http://localhost:8100/publish \
  -H "Content-Type: application/json" \
  -d '{
    "action_type": "send_welcome_letter",
    "target_system": "lob",
    "action_data": {
      "recipient_name": "John Doe",
      "recipient_address": {
        "line1": "123 Main St",
        "city": "Springfield",
        "state": "IL",
        "zip": "62701"
      },
      "template_id": "welcome_v1",
      "variables": {
        "first_name": "John",
        "account_number": "12345"
      }
    },
    "metadata": {
      "source": "test",
      "priority": "high"
    }
  }'
```

### 2. Check Workflow Execution

Visit Temporal UI: http://localhost:8080

- View workflow history
- See activity executions
- Check retry attempts
- Monitor workflow state

### 3. Check Agent Logs

```bash
# Supervisor routing logs
docker-compose logs -f supervisor-agent

# Letter agent execution logs
docker-compose logs -f letter-agent

# Temporal worker logs
docker-compose logs -f temporal-workers
```

### 4. Query Database

```bash
docker exec -it postgres psql -U admin -d liveggage

# Check actions
SELECT id, action_type, status, created_at FROM actions ORDER BY created_at DESC LIMIT 10;

# Check workflow IDs
SELECT id, temporal_workflow_id, status FROM actions WHERE temporal_workflow_id IS NOT NULL;
```

---

## Monitoring & Observability

### Grafana Dashboards

Visit http://localhost:3000
- Username: `admin`
- Password: `admin`

**Available Dashboards:**
- Kafka metrics
- PostgreSQL performance
- Temporal workflow statistics
- Agent response times
- Error rates

### Prometheus Metrics

Visit http://localhost:9090

**Key Metrics:**
- `kafka_topic_messages_total`
- `temporal_workflow_completed_total`
- `temporal_workflow_failed_total`
- `http_requests_total`

### Temporal UI

Visit http://localhost:8080

**Features:**
- Workflow execution history
- Activity retry attempts
- Worker status
- Namespace management

---

## Scaling

### Scale Temporal Workers

```bash
# Scale to 5 replicas
docker-compose up -d --scale temporal-workers=5

# Scale down to 2 replicas
docker-compose up -d --scale temporal-workers=2
```

### Scale AI Agents

```bash
# Edit docker-compose.yml
letter-agent:
  deploy:
    replicas: 3  # Add replicas
```

Then:
```bash
docker-compose up -d
```

### Kafka Partitions

```bash
# Increase partitions for better parallelism
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --alter \
  --topic actions.pending \
  --partitions 10
```

---

## Troubleshooting

### Issue: Temporal workers not connecting

**Check:**
```bash
docker-compose logs temporal-workers

# Verify Temporal is healthy
docker exec temporal tctl cluster health
```

**Solution:** Ensure Temporal is fully started before workers

### Issue: Kafka connection refused

**Check:**
```bash
docker-compose logs kafka

# Verify Kafka is ready
docker exec kafka kafka-broker-api-versions \
  --bootstrap-server localhost:9092
```

**Solution:** Wait for Kafka healthcheck to pass

### Issue: AI agents returning errors

**Check:**
```bash
# Verify OpenAI API key
docker-compose exec supervisor-agent env | grep OPENAI

# Check agent logs
docker-compose logs supervisor-agent
```

**Solution:** Ensure `OPENAI_API_KEY` is set in `.env`

### Issue: Database connection errors

**Check:**
```bash
# Verify PostgreSQL
docker exec postgres pg_isready -U admin -d liveggage

# Check database logs
docker-compose logs postgres
```

**Solution:** Ensure PostgreSQL healthcheck passes before starting services

---

## Production Deployment

### Kubernetes (Recommended)

```bash
# Use Kubernetes manifests
kubectl apply -f infrastructure/kubernetes/

# Or use Helm
helm install liveggage ./infrastructure/helm/liveggage
```

**Key Considerations:**
- Use managed Kafka (Confluent Cloud, AWS MSK)
- Use managed PostgreSQL (AWS RDS, Google Cloud SQL)
- Use Temporal Cloud for workflow management
- Configure HPA for agent autoscaling
- Use ingress controller for load balancing

### Docker Swarm

```bash
docker stack deploy -c docker-compose.yml liveggage
```

### Environment Variables in Production

**Never commit secrets!** Use:
- Kubernetes Secrets
- AWS Secrets Manager
- HashiCorp Vault
- Environment variable injection

---

## Backup & Recovery

### Database Backup

```bash
# Backup PostgreSQL
docker exec postgres pg_dump -U admin liveggage > backup.sql

# Restore
docker exec -i postgres psql -U admin liveggage < backup.sql
```

### Kafka Topic Backup

```bash
# Use Kafka MirrorMaker or Confluent Replicator
# Or export to S3 using Kafka Connect
```

### Temporal Workflow History

Temporal stores workflow history in `temporal-postgres`. Back it up regularly.

---

## Security Best Practices

1. **API Keys**: Use secret management (Vault, AWS Secrets Manager)
2. **Network**: Use private networks for internal communication
3. **Authentication**: Add OAuth2/JWT to Publisher API
4. **TLS**: Enable TLS for Kafka, PostgreSQL, Temporal
5. **Firewall**: Only expose necessary ports (8100, 8080, 3000)
6. **Logging**: Mask sensitive data in logs
7. **Rate Limiting**: Add rate limiting to Publisher API

---

## Maintenance

### Clean Up Old Docker Resources

```bash
# Remove stopped containers
docker-compose down

# Remove volumes (WARNING: deletes all data)
docker-compose down -v

# Rebuild from scratch
docker-compose build --no-cache
docker-compose up -d
```

### Update Services

```bash
# Pull latest images
docker-compose pull

# Rebuild custom services
docker-compose build

# Restart with new images
docker-compose up -d
```

---

## Support

- **Documentation**: See `/docs` folder
- **Issues**: GitHub Issues
- **Architecture**: See `RESTRUCTURING_PLAN.md`
- **Agents**: See `AGENTS_LANGCHAIN_IMPLEMENTATION.md`

---

**Version:** 1.0
**Last Updated:** December 19, 2025
