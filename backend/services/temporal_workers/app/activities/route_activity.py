"""Activity for routing actions to appropriate agents via supervisor."""

import os
from typing import Dict, Any
from temporalio import activity
import httpx


@activity.defn
async def route_to_supervisor(action_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Route action to appropriate agent via supervisor service.

    This activity calls the supervisor agent to determine which
    specialized agent should handle the action.

    Args:
        action_data: Action data dictionary

    Returns:
        Dict with agent_name and agent_url

    Raises:
        Exception: If routing fails
    """
    supervisor_url = os.getenv("SUPERVISOR_URL", "http://supervisor:8000")

    activity.logger.info(
        "routing_action",
        action_id=action_data['id'],
        action_type=action_data['action_type'],
        supervisor_url=supervisor_url
    )

    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.post(
                f"{supervisor_url}/route",
                json=action_data
            )

            # Heartbeat to show activity is alive
            activity.heartbeat(f"Routing action {action_data['id']}")

            if response.status_code != 200:
                error_msg = f"Supervisor routing failed with status {response.status_code}: {response.text}"
                activity.logger.error(
                    "routing_failed",
                    action_id=action_data['id'],
                    status_code=response.status_code,
                    error=response.text
                )
                raise Exception(error_msg)

            result = response.json()

            activity.logger.info(
                "routing_successful",
                action_id=action_data['id'],
                agent_name=result.get('agent_name'),
                agent_url=result.get('agent_url')
            )

            # Heartbeat with result
            activity.heartbeat(f"Routed to {result.get('agent_name')}")

            return result

    except httpx.TimeoutException as e:
        activity.logger.error(
            "routing_timeout",
            action_id=action_data['id'],
            error=str(e)
        )
        raise Exception(f"Supervisor routing timeout: {str(e)}")

    except Exception as e:
        activity.logger.error(
            "routing_error",
            action_id=action_data['id'],
            error=str(e)
        )
        raise
