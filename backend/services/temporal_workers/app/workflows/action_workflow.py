"""Main Temporal workflow for action processing with automatic compensation (Saga pattern)."""

from datetime import timedelta
from typing import Dict, Any, List
from temporalio import workflow
from temporalio.common import RetryPolicy
import structlog

# Import activities using Temporal's safe import mechanism
with workflow.unsafe.imports_passed_through():
    from ..activities.route_activity import route_to_supervisor
    from ..activities.execute_activity import execute_action
    from ..activities.compensate_activity import compensate_action
    from ..activities.update_status_activity import update_action_status

logger = structlog.get_logger()


@workflow.defn(name="ActionWorkflow")
class ActionWorkflow:
    """
    Main Temporal workflow for action processing.

    This workflow implements the Saga pattern with automatic compensation
    on failure. Temporal handles all state management, retries, and
    compensation automatically.

    Flow:
    1. Update action status to 'processing'
    2. Route to appropriate agent via supervisor
    3. Execute action via specialized agent
    4. Mark as completed
    5. On failure: Compensate all completed steps
    """

    def __init__(self):
        """Initialize workflow state."""
        self.completed_steps: List[Dict[str, Any]] = []

    @workflow.run
    async def run(self, action_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute action workflow with automatic state management.

        Args:
            action_data: Action data from Kafka message

        Returns:
            Dict with workflow result
        """
        action_id = action_data['id']

        workflow.logger.info(
            "workflow_started",
            workflow_id=workflow.info().workflow_id,
            action_id=action_id,
            action_type=action_data['action_type']
        )

        try:
            # Step 1: Update status to processing
            await workflow.execute_activity(
                update_action_status,
                args=[action_id, 'processing', None],
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(
                    maximum_attempts=3,
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=10)
                )
            )

            workflow.logger.info("action_status_updated", action_id=action_id, status="processing")

            # Step 2: Route to appropriate agent via supervisor
            routing_result = await workflow.execute_activity(
                route_to_supervisor,
                args=[action_data],
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(
                    maximum_attempts=3,
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=10)
                )
            )

            self.completed_steps.append({
                'step': 'route',
                'result': routing_result,
                'action_id': action_id
            })

            workflow.logger.info(
                "action_routed",
                action_id=action_id,
                agent_name=routing_result.get('agent_name'),
                agent_url=routing_result.get('agent_url')
            )

            # Step 3: Execute action via specialized agent
            execution_result = await workflow.execute_activity(
                execute_action,
                args=[routing_result['agent_url'], action_data],
                start_to_close_timeout=timedelta(minutes=5),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(
                    maximum_attempts=3,
                    initial_interval=timedelta(seconds=2),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=30)
                )
            )

            self.completed_steps.append({
                'step': 'execute',
                'result': execution_result,
                'action_id': action_id
            })

            workflow.logger.info(
                "action_executed",
                action_id=action_id,
                execution_status=execution_result.get('status')
            )

            # Step 4: Mark as completed
            await workflow.execute_activity(
                update_action_status,
                args=[action_id, 'completed', execution_result],
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(maximum_attempts=3)
            )

            workflow.logger.info("workflow_completed", action_id=action_id)

            return {
                'status': 'completed',
                'action_id': action_id,
                'result': execution_result,
                'workflow_id': workflow.info().workflow_id,
                'run_id': workflow.info().run_id
            }

        except Exception as e:
            workflow.logger.error(
                "workflow_failed",
                action_id=action_id,
                error=str(e),
                completed_steps=len(self.completed_steps)
            )

            # Execute compensation for all completed steps
            await self._compensate()

            # Mark action as failed
            try:
                await workflow.execute_activity(
                    update_action_status,
                    args=[action_id, 'failed', {'error': str(e)}],
                    start_to_close_timeout=timedelta(seconds=10),
                    retry_policy=RetryPolicy(maximum_attempts=5)
                )
            except Exception as update_error:
                workflow.logger.error(
                    "failed_status_update_error",
                    action_id=action_id,
                    error=str(update_error)
                )

            return {
                'status': 'failed',
                'action_id': action_id,
                'error': str(e),
                'workflow_id': workflow.info().workflow_id,
                'run_id': workflow.info().run_id
            }

    async def _compensate(self):
        """
        Execute compensation actions for all completed steps in reverse order.

        This implements the Saga pattern's compensation logic, automatically
        rolling back completed operations.
        """
        if not self.completed_steps:
            workflow.logger.info("no_steps_to_compensate")
            return

        workflow.logger.info(
            "compensation_started",
            steps_to_compensate=len(self.completed_steps)
        )

        # Process steps in reverse order (LIFO)
        for step in reversed(self.completed_steps):
            try:
                await workflow.execute_activity(
                    compensate_action,
                    args=[step],
                    start_to_close_timeout=timedelta(minutes=2),
                    retry_policy=RetryPolicy(
                        maximum_attempts=5,
                        initial_interval=timedelta(seconds=2),
                        backoff_coefficient=2.0,
                        maximum_interval=timedelta(seconds=30)
                    )
                )

                workflow.logger.info(
                    "step_compensated",
                    step_type=step['step'],
                    action_id=step.get('action_id')
                )

            except Exception as e:
                # Log compensation failure but continue with other compensations
                workflow.logger.error(
                    "compensation_failed",
                    step_type=step['step'],
                    action_id=step.get('action_id'),
                    error=str(e)
                )
                # Continue compensating other steps even if one fails

        workflow.logger.info("compensation_completed")
