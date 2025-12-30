"""Activity for compensating failed workflow steps (Saga pattern)."""

from typing import Dict, Any
from temporalio import activity
import httpx


@activity.defn
async def compensate_action(step: Dict[str, Any]) -> None:
    """
    Execute compensation for a completed workflow step.

    This activity implements the compensation logic for the Saga pattern,
    rolling back completed operations when a workflow fails.

    Args:
        step: Step data containing step type and result

    Raises:
        Exception: If compensation fails
    """
    step_type = step['step']
    action_id = step.get('action_id')
    result = step.get('result', {})

    activity.logger.info(
        "compensating_step",
        step_type=step_type,
        action_id=action_id
    )

    try:
        if step_type == 'execute':
            # Compensate execution step by calling agent's compensation endpoint
            await _compensate_execution(result, action_id)

        elif step_type == 'route':
            # Routing typically doesn't need compensation
            # It's a read-only operation
            activity.logger.info(
                "route_step_no_compensation",
                action_id=action_id
            )

        else:
            activity.logger.warning(
                "unknown_step_type",
                step_type=step_type,
                action_id=action_id
            )

        activity.logger.info(
            "compensation_successful",
            step_type=step_type,
            action_id=action_id
        )

    except Exception as e:
        activity.logger.error(
            "compensation_error",
            step_type=step_type,
            action_id=action_id,
            error=str(e)
        )
        raise


async def _compensate_execution(result: Dict[str, Any], action_id: str):
    """
    Compensate an execution step.

    This calls the agent's compensation endpoint (if available)
    to undo the action that was performed.

    Args:
        result: Execution result from the agent
        action_id: Action ID

    Raises:
        Exception: If compensation fails
    """
    compensation_url = result.get('compensation_url')

    if not compensation_url:
        activity.logger.info(
            "no_compensation_url",
            action_id=action_id,
            message="Agent did not provide compensation URL, skipping"
        )
        return

    activity.logger.info(
        "calling_compensation_endpoint",
        action_id=action_id,
        compensation_url=compensation_url
    )

    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.post(
                compensation_url,
                json={'action_id': action_id}
            )

            activity.heartbeat(f"Compensating action {action_id}")

            if response.status_code != 200:
                error_msg = f"Compensation failed with status {response.status_code}: {response.text}"
                activity.logger.error(
                    "compensation_request_failed",
                    action_id=action_id,
                    status_code=response.status_code,
                    error=response.text
                )
                raise Exception(error_msg)

            activity.logger.info(
                "compensation_request_successful",
                action_id=action_id
            )

    except httpx.TimeoutException as e:
        activity.logger.error(
            "compensation_timeout",
            action_id=action_id,
            error=str(e)
        )
        raise Exception(f"Compensation timeout: {str(e)}")

    except Exception as e:
        activity.logger.error(
            "compensation_request_error",
            action_id=action_id,
            error=str(e)
        )
        raise
