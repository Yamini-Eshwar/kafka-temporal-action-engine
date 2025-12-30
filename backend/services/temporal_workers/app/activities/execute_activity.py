"""Activity for executing actions via specialized agents."""

from typing import Dict, Any
from temporalio import activity
import httpx


@activity.defn
async def execute_action(agent_url: str, action_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Execute action via specialized agent.

    This activity calls the specialized agent's execute endpoint
    to perform the actual action (e.g., send letter, send email).

    Args:
        agent_url: URL of the specialized agent
        action_data: Action data dictionary

    Returns:
        Dict with execution result

    Raises:
        Exception: If execution fails
    """
    activity.logger.info(
        "executing_action",
        action_id=action_data['id'],
        action_type=action_data['action_type'],
        agent_url=agent_url
    )

    try:
        async with httpx.AsyncClient(timeout=60.0) as client:
            # Heartbeat before execution
            activity.heartbeat("Starting action execution")

            response = await client.post(
                f"{agent_url}/execute",
                json=action_data
            )

            # Heartbeat after request
            activity.heartbeat("Action execution in progress")

            if response.status_code != 200:
                error_msg = f"Agent execution failed with status {response.status_code}: {response.text}"
                activity.logger.error(
                    "execution_failed",
                    action_id=action_data['id'],
                    agent_url=agent_url,
                    status_code=response.status_code,
                    error=response.text
                )
                raise Exception(error_msg)

            result = response.json()

            # Check if agent reported failure in result
            if result.get('status') == 'failed':
                error_msg = f"Action execution failed: {result.get('error', 'Unknown error')}"
                activity.logger.error(
                    "execution_failed_by_agent",
                    action_id=action_data['id'],
                    error=result.get('error')
                )
                raise Exception(error_msg)

            activity.logger.info(
                "execution_successful",
                action_id=action_data['id'],
                result_status=result.get('status')
            )

            # Final heartbeat
            activity.heartbeat("Action execution completed")

            return result

    except httpx.TimeoutException as e:
        activity.logger.error(
            "execution_timeout",
            action_id=action_data['id'],
            agent_url=agent_url,
            error=str(e)
        )
        raise Exception(f"Agent execution timeout: {str(e)}")

    except Exception as e:
        activity.logger.error(
            "execution_error",
            action_id=action_data['id'],
            agent_url=agent_url,
            error=str(e)
        )
        raise
