"""
Letter Agent - FastAPI service for sending physical letters via Lob API.

Uses LangChain 1.2.0 for intelligent letter processing and templating.
"""

import os
from contextlib import asynccontextmanager
from typing import Dict, Any
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field, ConfigDict
import structlog

from .agent import LetterAgent

# Configure structured logging
structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer()
    ]
)

logger = structlog.get_logger()

# Global agent instance
agent: LetterAgent | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup/shutdown."""
    global agent

    # Startup
    lob_api_key = os.getenv("LOB_API_KEY")
    if not lob_api_key:
        logger.warning("lob_api_key_not_set")

    agent = LetterAgent(lob_api_key=lob_api_key)
    logger.info("letter_agent_started")

    yield

    # Shutdown
    logger.info("letter_agent_stopped")


app = FastAPI(
    title="Letter Agent",
    description="AI-powered letter sending agent using LangChain 1.2.0",
    version="1.0.0",
    lifespan=lifespan
)


class ExecuteActionRequest(BaseModel):
    """Request model for executing a letter action."""
    id: str = Field(..., description="Action ID")
    action_type: str = Field(..., description="Action type")
    target_system: str = Field(..., description="Target system (lob)")
    action_data: Dict[str, Any] = Field(..., description="Letter data")

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "id": "action-123",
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
                }
            }
        }
    )


class ExecuteActionResponse(BaseModel):
    """Response model for executed action."""
    status: str = Field(..., description="Execution status")
    letter_id: str | None = Field(None, description="Lob letter ID")
    tracking_url: str | None = Field(None, description="Letter tracking URL")
    compensation_url: str | None = Field(None, description="Compensation endpoint URL")
    error: str | None = Field(None, description="Error message if failed")


@app.get("/health", status_code=status.HTTP_200_OK)
async def health_check():
    """Health check endpoint."""
    return {
        "status": "healthy",
        "service": "letter_agent",
        "version": "1.0.0",
        "langchain_version": "1.2.0"
    }


@app.post("/execute", response_model=ExecuteActionResponse, status_code=status.HTTP_200_OK)
async def execute_action(request: ExecuteActionRequest):
    """
    Execute letter sending action.

    This endpoint uses LangChain 1.2.0 to intelligently process the letter
    request, validate inputs, and send via Lob API.

    Args:
        request: Letter action data

    Returns:
        ExecuteActionResponse with letter tracking info

    Raises:
        HTTPException: If execution fails
    """
    if not agent:
        logger.error("agent_not_initialized")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Letter agent not initialized"
        )

    try:
        result = await agent.execute(request.model_dump())

        if result["status"] == "failed":
            return ExecuteActionResponse(
                status="failed",
                error=result.get("error", "Unknown error")
            )

        return ExecuteActionResponse(
            status="completed",
            letter_id=result.get("letter_id"),
            tracking_url=result.get("tracking_url"),
            compensation_url=f"http://letter-agent:8000/compensate/{result.get('letter_id')}"
        )

    except Exception as e:
        logger.error("execute_action_error", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Action execution failed: {str(e)}"
        )


@app.post("/compensate/{letter_id}", status_code=status.HTTP_200_OK)
async def compensate_action(letter_id: str):
    """
    Compensate (cancel/void) a letter.

    This endpoint is called by Temporal compensation activities
    to rollback a letter sending action.

    Args:
        letter_id: Lob letter ID to compensate

    Returns:
        Compensation result
    """
    if not agent:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Letter agent not initialized"
        )

    try:
        result = await agent.compensate(letter_id)
        return result

    except Exception as e:
        logger.error("compensate_error", letter_id=letter_id, error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Compensation failed: {str(e)}"
        )


@app.get("/capabilities", status_code=status.HTTP_200_OK)
async def get_capabilities():
    """Get agent capabilities."""
    return {
        "agent_name": "letter_agent",
        "capabilities": [
            "send_welcome_letter",
            "send_promotional_letter",
            "send_notice",
            "send_reminder"
        ],
        "target_systems": ["lob"],
        "supports_compensation": True,
        "langchain_version": "1.2.0",
        "model": "gpt-4o-mini"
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
