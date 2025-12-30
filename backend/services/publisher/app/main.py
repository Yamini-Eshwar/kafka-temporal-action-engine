"""FastAPI application for Kafka Publisher Service."""

import os
from contextlib import asynccontextmanager
from typing import Dict, Any
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field, ConfigDict
import structlog

from .publisher import ActionPublisher

# Configure structured logging
structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer()
    ]
)

logger = structlog.get_logger()

# Global publisher instance
publisher: ActionPublisher | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup/shutdown."""
    global publisher

    # Startup
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    schema_registry_url = os.getenv("SCHEMA_REGISTRY_URL")
    topic = os.getenv("KAFKA_TOPIC", "actions.pending")

    publisher = ActionPublisher(
        bootstrap_servers=bootstrap_servers,
        schema_registry_url=schema_registry_url,
        topic=topic
    )

    logger.info(
        "publisher_service_started",
        kafka_servers=bootstrap_servers,
        topic=topic
    )

    yield

    # Shutdown
    if publisher:
        publisher.close()
    logger.info("publisher_service_stopped")


app = FastAPI(
    title="Liveggage Publisher Service",
    description="Kafka publisher for action messages in Liveggage Agent System",
    version="1.0.0",
    lifespan=lifespan
)


class PublishActionRequest(BaseModel):
    """Request model for publishing an action."""
    action_type: str = Field(..., description="Type of action to execute", example="send_welcome_letter")
    target_system: str = Field(..., description="Target system for execution", example="lob")
    action_data: Dict[str, Any] = Field(..., description="Action-specific data")
    metadata: Dict[str, Any] | None = Field(default=None, description="Optional metadata")

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "action_type": "send_welcome_letter",
                "target_system": "lob",
                "action_data": {
                    "recipient_name": "John Doe",
                    "recipient_address": "123 Main St, Springfield, IL 62701",
                    "template_id": "welcome_v1"
                },
                "metadata": {
                    "source": "rules_engine",
                    "priority": "high",
                    "campaign_id": "welcome_2025_q1"
                }
            }
        }
    )


class PublishActionResponse(BaseModel):
    """Response model for published action."""
    action_id: str = Field(..., description="UUID of the created action")
    status: str = Field(default="published", description="Publication status")
    message: str = Field(default="Action published successfully")


@app.get("/health", status_code=status.HTTP_200_OK)
async def health_check():
    """Health check endpoint."""
    return {
        "status": "healthy",
        "service": "publisher",
        "version": "1.0.0"
    }


@app.post("/publish", response_model=PublishActionResponse, status_code=status.HTTP_201_CREATED)
async def publish_action(request: PublishActionRequest):
    """
    Publish an action message to Kafka.

    This endpoint accepts action data and publishes it to the Kafka topic
    for processing by the consumer service.

    Args:
        request: Action data to publish

    Returns:
        PublishActionResponse with action_id

    Raises:
        HTTPException: If publishing fails
    """
    if not publisher:
        logger.error("publisher_not_initialized")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Publisher service not initialized"
        )

    try:
        action_id = await publisher.publish_action(
            action_type=request.action_type,
            target_system=request.target_system,
            action_data=request.action_data,
            metadata=request.metadata
        )

        return PublishActionResponse(
            action_id=action_id,
            status="published",
            message="Action published successfully"
        )

    except Exception as e:
        logger.error("publish_endpoint_error", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to publish action: {str(e)}"
        )


@app.get("/", status_code=status.HTTP_200_OK)
async def root():
    """Root endpoint with service information."""
    return {
        "service": "Liveggage Publisher Service",
        "version": "1.0.0",
        "description": "Kafka publisher for action messages",
        "endpoints": {
            "health": "/health",
            "publish": "/publish",
            "docs": "/docs"
        }
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
