"""FastAPI application for Supervisor Agent Service."""

import os
from contextlib import asynccontextmanager
from typing import Dict, Any
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field
import structlog

from .supervisor import SupervisorAgent

# Configure structured logging
structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer()
    ]
)

logger = structlog.get_logger()

# Global supervisor instance
supervisor: SupervisorAgent | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup/shutdown."""
    global supervisor

    # Startup
    rules_file = os.getenv("ROUTING_RULES_FILE")
    supervisor = SupervisorAgent(rules_file=rules_file)

    logger.info("supervisor_service_started")

    yield

    # Shutdown
    logger.info("supervisor_service_stopped")


app = FastAPI(
    title="Liveggage Supervisor Agent",
    description="Hybrid routing supervisor with rule-based and LLM fallback",
    version="1.0.0",
    lifespan=lifespan
)


class RouteActionRequest(BaseModel):
    """Request model for routing an action."""
    id: str = Field(..., description="Action ID")
    action_type: str = Field(..., description="Type of action", example="send_welcome_letter")
    target_system: str = Field(..., description="Target system", example="lob")
    action_data: Dict[str, Any] = Field(..., description="Action-specific data")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Optional metadata")


class RouteActionResponse(BaseModel):
    """Response model for routed action."""
    agent_name: str = Field(..., description="Name of the selected agent")
    agent_url: str = Field(..., description="URL of the selected agent")
    routing_method: str = Field(..., description="Routing method used (rule-based or llm-based)")
    capabilities: list = Field(..., description="Agent capabilities")


@app.get("/health", status_code=status.HTTP_200_OK)
async def health_check():
    """Health check endpoint."""
    return {
        "status": "healthy",
        "service": "supervisor",
        "version": "1.0.0"
    }


@app.post("/route", response_model=RouteActionResponse, status_code=status.HTTP_200_OK)
async def route_action(request: Dict[str, Any]):
    """
    Route action to appropriate specialized agent.

    This endpoint receives action data and determines which specialized
    agent should handle it using hybrid routing (rules + LLM).

    Args:
        request: Action data

    Returns:
        RouteActionResponse with agent information

    Raises:
        HTTPException: If routing fails
    """
    if not supervisor:
        logger.error("supervisor_not_initialized")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Supervisor service not initialized"
        )

    try:
        result = await supervisor.route_action(request)

        if result.get('status') == 'failed':
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result.get('error', 'Routing failed')
            )

        return result

    except HTTPException:
        raise
    except Exception as e:
        logger.error("routing_error", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Routing failed: {str(e)}"
        )


@app.get("/agents", status_code=status.HTTP_200_OK)
async def get_agents():
    """
    Get status of all registered agents.

    Returns:
        Dict with agent information and routing rules
    """
    if not supervisor:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Supervisor service not initialized"
        )

    return supervisor.get_agent_status()


@app.get("/", status_code=status.HTTP_200_OK)
async def root():
    """Root endpoint with service information."""
    return {
        "service": "Liveggage Supervisor Agent",
        "version": "1.0.0",
        "description": "Hybrid routing supervisor with rule-based and LLM fallback",
        "endpoints": {
            "health": "/health",
            "route": "/route",
            "agents": "/agents",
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
