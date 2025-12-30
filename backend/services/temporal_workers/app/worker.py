"""Temporal worker main entry point."""

import os
import asyncio
import structlog
from temporalio.client import Client
from temporalio.worker import Worker

from .workflows import ActionWorkflow
from .activities import (
    route_to_supervisor,
    execute_action,
    compensate_action,
    update_action_status
)

# Configure structured logging
structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer()
    ]
)

logger = structlog.get_logger()


async def main():
    """
    Main worker entry point.

    Connects to Temporal server and starts worker to process workflows
    and activities on the action-processing task queue.
    """
    # Get configuration from environment
    temporal_address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    task_queue = os.getenv("TASK_QUEUE", "action-processing")
    max_concurrent_workflows = int(os.getenv("MAX_CONCURRENT_WORKFLOWS", "100"))
    max_concurrent_activities = int(os.getenv("MAX_CONCURRENT_ACTIVITIES", "50"))
    worker_identity = os.getenv("WORKER_IDENTITY", f"worker-{os.getpid()}")

    logger.info(
        "worker_starting",
        temporal_address=temporal_address,
        task_queue=task_queue,
        max_concurrent_workflows=max_concurrent_workflows,
        max_concurrent_activities=max_concurrent_activities,
        worker_identity=worker_identity
    )

    try:
        # Connect to Temporal server
        client = await Client.connect(
            temporal_address,
            namespace="default"
        )

        logger.info("temporal_client_connected", address=temporal_address)

        # Create worker with workflows and activities
        worker = Worker(
            client,
            task_queue=task_queue,
            workflows=[ActionWorkflow],
            activities=[
                route_to_supervisor,
                execute_action,
                compensate_action,
                update_action_status
            ],
            max_concurrent_workflow_tasks=max_concurrent_workflows,
            max_concurrent_activities=max_concurrent_activities,
            identity=worker_identity
        )

        logger.info(
            "worker_started",
            workflows=["ActionWorkflow"],
            activities=[
                "route_to_supervisor",
                "execute_action",
                "compensate_action",
                "update_action_status"
            ]
        )

        # Run worker (blocks until shutdown)
        await worker.run()

    except KeyboardInterrupt:
        logger.info("worker_interrupted")
    except Exception as e:
        logger.error("worker_error", error=str(e))
        raise
    finally:
        logger.info("worker_stopped")


if __name__ == "__main__":
    asyncio.run(main())
