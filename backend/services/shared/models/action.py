"""
Action data model and schemas.
Pydantic 2.12.5 + SQLAlchemy 2.0.45 best practices (December 2025).

References:
- https://docs.pydantic.dev/latest/concepts/models/
- https://docs.sqlalchemy.org/en/20/orm/
"""

from datetime import datetime
from enum import Enum
from typing import Dict, Any, Annotated
from uuid import UUID
from pydantic import BaseModel, Field, ConfigDict
from sqlalchemy import Column, String, DateTime, Text, Index
from sqlalchemy.dialects.postgresql import UUID as PG_UUID, JSONB
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.sql import func


# SQLAlchemy 2.0 style: Use DeclarativeBase instead of declarative_base()
class Base(DeclarativeBase):
    """Base class for all SQLAlchemy models."""
    pass


class ActionStatus(str, Enum):
    """Action processing status."""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class ActionSchema(BaseModel):
    """
    Pydantic schema for action messages.

    Best Practices (Pydantic 2.12.5):
    - Use Annotated for field metadata
    - Use ConfigDict instead of class Config
    - Field validation is automatic with type hints
    """
    # Python 3.13 native union syntax for optional fields
    id: str | None = None
    action_type: Annotated[str, Field(description="Type of action to execute")]
    target_system: Annotated[str, Field(description="Target system for execution")]
    action_data: Annotated[Dict[str, Any], Field(description="Action-specific data")]
    idempotency_key: str | None = None
    workflow_id: str | None = None
    metadata: Dict[str, Any] = Field(default_factory=dict)
    timestamp: int | None = None

    # Pydantic 2.0+ uses model_config instead of class Config
    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "action_type": "send_welcome_letter",
                "target_system": "lob",
                "action_data": {
                    "recipient_name": "John Doe",
                    "recipient_address": "123 Main St",
                    "template_id": "welcome_v1"
                },
                "metadata": {
                    "source": "rules_engine",
                    "priority": "high"
                }
            }
        }
    )


class Action(Base):
    """SQLAlchemy model for actions table."""
    __tablename__ = "actions"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, server_default=func.uuid_generate_v4())
    action_type = Column(String(100), nullable=False, index=True)
    action_data = Column(JSONB, nullable=False)
    status = Column(String(50), nullable=False, default=ActionStatus.PENDING.value, index=True)
    target_system = Column(String(100), nullable=False, index=True)
    idempotency_key = Column(String(255), unique=True, nullable=False, index=True)
    temporal_workflow_id = Column(String(255), index=True)
    temporal_run_id = Column(String(255))
    created_at = Column(DateTime(timezone=True), server_default=func.now(), index=True)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())
    completed_at = Column(DateTime(timezone=True))
    error_message = Column(Text)
    action_metadata = Column("metadata", JSONB)  # Renamed to avoid SQLAlchemy conflict

    __table_args__ = (
        Index('idx_actions_status_created', 'status', 'created_at'),
        Index('idx_actions_target_type', 'target_system', 'action_type'),
    )

    def to_dict(self) -> Dict[str, Any]:
        """Convert action to dictionary."""
        return {
            "id": str(self.id),
            "action_type": self.action_type,
            "action_data": self.action_data,
            "status": self.status,
            "target_system": self.target_system,
            "idempotency_key": self.idempotency_key,
            "temporal_workflow_id": self.temporal_workflow_id,
            "temporal_run_id": self.temporal_run_id,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "error_message": self.error_message,
            "metadata": self.metadata,
        }
