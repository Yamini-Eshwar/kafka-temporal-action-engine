"""
Borrower Communication Request data model.
Supports complex nested BorrowerCommunicationRequested Avro schema.

Database Design Strategy:
- Frequently queried fields → Separate indexed columns
- Complete nested data → JSONB column for flexibility
- Best of both worlds: Performance + Flexibility
"""

from datetime import datetime
from enum import Enum
from typing import Dict, Any
from sqlalchemy import Column, String, DateTime, Text, Index, Boolean
from sqlalchemy.dialects.postgresql import UUID as PG_UUID, JSONB
from sqlalchemy.sql import func
from .action import Base  # Reuse the Base class


class Priority(str, Enum):
    """Message priority levels."""
    HIGH = "HIGH"
    NORMAL = "NORMAL"
    LOW = "LOW"


class TaskType(str, Enum):
    """Borrower communication task types."""
    WELCOME_LETTER = "WELCOME_LETTER"
    GOODBYE_LETTER = "GOODBYE_LETTER"
    DELINQUENCY_NOTICE = "DELINQUENCY_NOTICE"
    LATE_CHARGE_NOTICE = "LATE_CHARGE_NOTICE"
    ARM_RATE_RESET_NOTICE = "ARM_RATE_RESET_NOTICE"
    IRS_1098_STATEMENT = "IRS_1098_STATEMENT"
    BREACH_LETTER = "BREACH_LETTER"


class Department(str, Enum):
    """Servicing departments."""
    LOAN_BOARDING = "loan_boarding"
    LOAN_ADMIN = "loan_admin"
    ESCROW = "escrow"
    LOSS_MITIGATION = "loss_mitigation"
    BANKRUPTCY = "bankruptcy"


class RequestStatus(str, Enum):
    """Processing status for communication requests."""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class BorrowerCommunicationRequest(Base):
    """
    SQLAlchemy model for borrower communication requests.

    Design:
    - Top-level message fields (messageId, priority) as columns
    - Frequently queried nested fields (task_type, loan_id, borrower_id) as columns
    - Full nested payload stored in JSONB for complete access
    """
    __tablename__ = "borrower_communication_requests"

    # Primary Key
    id = Column(PG_UUID(as_uuid=True), primary_key=True, server_default=func.uuid_generate_v4())

    # Top-Level Message Fields
    message_id = Column(String(255), unique=True, nullable=False, index=True)
    correlation_id = Column(String(255), nullable=False, index=True)
    timestamp = Column(DateTime(timezone=True), nullable=False)
    version = Column(String(20), nullable=False, default="1.1")
    priority = Column(String(20), nullable=False, index=True)  # HIGH, NORMAL, LOW
    retry_count = Column(Integer, nullable=False, default=0)
    max_retries = Column(Integer, nullable=False, default=3)

    # Metadata Fields (extracted for quick access)
    source_system = Column(String(100), nullable=False, index=True)  # e.g., VAIDA
    user_id = Column(String(255))
    tenant_id = Column(String(255), nullable=False, index=True)
    classification = Column(String(20), nullable=False)  # PII, PHI, PUBLIC

    # Task Fields (frequently queried)
    task_type = Column(String(100), nullable=False, index=True)
    department = Column(String(100), nullable=False, index=True)
    loan_id = Column(String(255), nullable=False, index=True)
    batch_id = Column(String(255), index=True)
    requested_execution_date = Column(DateTime(timezone=True))

    # Borrower Fields (frequently queried for lookups)
    borrower_id = Column(String(255), nullable=False, index=True)
    borrower_email = Column(String(255), index=True)
    borrower_first_name = Column(String(255))
    borrower_last_name = Column(String(255))
    borrower_language = Column(String(10), default="EN")

    # Communication Fields
    template_code = Column(String(100), nullable=False, index=True)
    allow_llm_assist = Column(Boolean, default=False)

    # Complete Nested Data (JSONB for flexibility)
    payload = Column(JSONB, nullable=False)  # Full nested payload
    metadata_json = Column("metadata", JSONB)  # Full metadata object
    security = Column(JSONB)  # Security fields (encryption, signature)

    # Processing Status
    status = Column(String(50), nullable=False, default=RequestStatus.PENDING.value, index=True)
    temporal_workflow_id = Column(String(255), index=True)
    temporal_run_id = Column(String(255))

    # Audit Timestamps
    created_at = Column(DateTime(timezone=True), server_default=func.now(), index=True)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())
    completed_at = Column(DateTime(timezone=True))

    # Error Tracking
    error_message = Column(Text)

    # Composite Indexes for Common Query Patterns
    __table_args__ = (
        # Query by status and priority for processing queues
        Index('idx_bcr_status_priority_created', 'status', 'priority', 'created_at'),

        # Query by tenant and task type for reporting
        Index('idx_bcr_tenant_task_type', 'tenant_id', 'task_type'),

        # Query by loan_id for loan-specific communications
        Index('idx_bcr_loan_id_created', 'loan_id', 'created_at'),

        # Query by borrower for borrower-specific communications
        Index('idx_bcr_borrower_id_created', 'borrower_id', 'created_at'),

        # Query by department for departmental queues
        Index('idx_bcr_department_status', 'department', 'status'),
    )

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for API responses."""
        return {
            "id": str(self.id),
            "message_id": self.message_id,
            "correlation_id": self.correlation_id,
            "timestamp": self.timestamp.isoformat() if self.timestamp else None,
            "version": self.version,
            "priority": self.priority,
            "retry_count": self.retry_count,
            "max_retries": self.max_retries,
            "metadata": {
                "source": self.source_system,
                "userId": self.user_id,
                "tenantId": self.tenant_id,
                "classification": self.classification
            },
            "task": {
                "taskType": self.task_type,
                "department": self.department,
                "loanId": self.loan_id,
                "batchId": self.batch_id,
                "requestedExecutionDate": self.requested_execution_date.isoformat() if self.requested_execution_date else None
            },
            "borrower": {
                "borrowerId": self.borrower_id,
                "email": self.borrower_email,
                "firstName": self.borrower_first_name,
                "lastName": self.borrower_last_name,
                "language": self.borrower_language
            },
            "communication": {
                "templateCode": self.template_code,
                "allowLLMAssist": self.allow_llm_assist
            },
            "payload": self.payload,  # Full nested payload
            "status": self.status,
            "temporal_workflow_id": self.temporal_workflow_id,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "error_message": self.error_message
        }


# Import Integer here to avoid issues
from sqlalchemy import Integer
