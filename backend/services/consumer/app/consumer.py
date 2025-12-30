"""Kafka consumer that stores actions and triggers Temporal workflows."""

import json
import asyncio
from typing import Dict, Any
from pathlib import Path
from confluent_kafka import Consumer, KafkaException, KafkaError
import fastavro
from temporalio.client import Client as TemporalClient
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
import structlog

from database import get_db
import sys
sys.path.append(str(Path(__file__).parent.parent.parent))
from shared.models.action import Action

logger = structlog.get_logger()


class ActionConsumer:
    """Kafka consumer for action messages with Temporal workflow triggering."""

    def __init__(self, bootstrap_servers: str, group_id: str, topics: list[str], temporal_address: str, instance_id: str = "1", auto_offset_reset: str = "earliest"):
        """
        Initialize Action Consumer.

        Args:
            bootstrap_servers: Kafka bootstrap servers
            group_id: Consumer group ID
            topics: List of topics to subscribe to
            temporal_address: Temporal server address
            instance_id: a name badge for consumer instance 
            auto_offset_reset: Offset reset strategy
        """
        self.temporal_address = temporal_address
        self.temporal_client: TemporalClient | None = None
        self.topics = topics
        self.instance_id = instance_id  # Store for use in callbacks

        # Consumer configuration with 2025 best practices
        self.consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'client.id': f'{group_id}-instance-{instance_id}',  # kafka can identify each consumer
            'auto.offset.reset': auto_offset_reset,
            'enable.auto.commit': False,  # Manual commit for reliability
            'max.poll.interval.ms': 300000,  # 5 minutes
            'session.timeout.ms': 45000,
            'heartbeat.interval.ms': 3000,
            'fetch.min.bytes': 1,
            'fetch.wait.max.ms': 500,
        })

        # Load Avro schema
        schema_path = Path(__file__).parent.parent.parent / "shared" / "schemas" / "avro" / "action.avsc"
        with open(schema_path, 'r') as f:
            self.avro_schema = fastavro.parse_schema(json.load(f))

        logger.info(
            "consumer_initialized",
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            topics=topics,
            temporal_address=temporal_address
        )

    async def initialize(self):
        """Initialize Temporal client connection."""
        try:
            self.temporal_client = await TemporalClient.connect(
                self.temporal_address,
                namespace="default"
            )
            logger.info("temporal_client_connected", address=self.temporal_address)
        except Exception as e:
            logger.error("temporal_client_connection_failed", error=str(e))
            raise

    def _deserialize_avro(self, data: bytes) -> Dict[str, Any]:
        """
        Deserialize Avro message.

        Args:
            data: Serialized bytes

        Returns:
            Deserialized action data
        """
        from io import BytesIO
        input_stream = BytesIO(data)
        return fastavro.schemaless_reader(input_stream, self.avro_schema)

    async def _store_action(self, action_data: Dict[str, Any]) -> str | None:
        """
        Store action in database with idempotency check.

        Args:
            action_data: Action data from Kafka message

        Returns:
            action_id if newly created, None if duplicate
        """
        async with get_db() as session:
            try:
                # Use PostgreSQL INSERT ... ON CONFLICT DO NOTHING for idempotency
                stmt = pg_insert(Action).values(
                    id=action_data['id'],
                    action_type=action_data['action_type'],
                    target_system=action_data['target_system'],
                    action_data=action_data['action_data'],
                    idempotency_key=action_data['idempotency_key'],
                    status='pending',
                    action_metadata=action_data.get('metadata', {})
                ).on_conflict_do_nothing(
                    index_elements=['idempotency_key']
                ).returning(Action.id)

                result = await session.execute(stmt)
                await session.commit()

                row = result.first()
                if row:
                    action_id = str(row[0])
                    logger.info(
                        "action_stored",
                        action_id=action_id,
                        action_type=action_data['action_type'],
                        target_system=action_data['target_system']
                    )
                    return action_id
                else:
                    logger.info(
                        "action_duplicate_skipped",
                        idempotency_key=action_data['idempotency_key']
                    )
                    return None

            except Exception as e:
                logger.error(
                    "action_store_failed",
                    action_id=action_data.get('id'),
                    error=str(e)
                )
                raise

    async def _trigger_workflow(self, action_data: Dict[str, Any]) -> str:
        """
        Trigger Temporal workflow for action processing.

        Args:
            action_data: Action data

        Returns:
            workflow_id: Temporal workflow ID
        """
        if not self.temporal_client:
            raise RuntimeError("Temporal client not initialized")

        workflow_id = f"action-{action_data['id']}"

        try:
            # Start workflow (import dynamically to avoid circular imports)
            handle = await self.temporal_client.start_workflow(
                "ActionWorkflow",  # Workflow type name
                action_data,
                id=workflow_id,
                task_queue="action-processing",
                # Workflow execution timeout (max time for entire workflow)
                execution_timeout=timedelta(hours=1),
            )

            logger.info(
                "workflow_triggered",
                workflow_id=workflow_id,
                run_id=handle.run_id,
                action_id=action_data['id']
            )

            return workflow_id

        except Exception as e:
            logger.error(
                "workflow_trigger_failed",
                workflow_id=workflow_id,
                action_id=action_data['id'],
                error=str(e)
            )
            raise

    async def consume_and_process(self):
        """
        Main consumer loop: consume messages, store in DB, and trigger workflows.

        This method runs indefinitely, processing messages from Kafka.
        """

        await self.initialize()
        def on_assign(consumer, partitions):
            logger.info("partitions_assigned", instance_id=self.instance_id, partitions=[p.partition for p in partitions])

        def on_revoke(consumer, partitions):
            logger.info("partitions_revoked", instance_id=self.instance_id, partitions=[p.partition for p in partitions])
        self.consumer.subscribe(self.topics, on_assign=on_assign, on_revoke=on_revoke)

        logger.info("consumer_started", topics=self.topics)

        try:
            while True:
                try:
                    # Poll for messages (1 second timeout)
                    msg = self.consumer.poll(timeout=1.0)

                    if msg is None:
                        continue

                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            # End of partition, not an error
                            continue
                        else:
                            logger.error("kafka_error", error=msg.error())
                            continue

                    # Deserialize message
                    action_data = self._deserialize_avro(msg.value())

                    logger.info(
                        "message_received",
                        action_id=action_data['id'],
                        action_type=action_data['action_type'],
                        partition=msg.partition(),
                        offset=msg.offset()
                    )

                    # Store in database (with idempotency check)
                    action_id = await self._store_action(action_data)

                    if action_id:
                        # Only trigger workflow if action was newly created
                        workflow_id = await self._trigger_workflow(action_data)

                        # Update action with workflow ID
                        async with get_db() as session:
                            result = await session.execute(
                                select(Action).where(Action.id == action_id)
                            )
                            action = result.scalar_one_or_none()
                            if action:
                                action.temporal_workflow_id = workflow_id
                                await session.commit()

                    # Commit offset only after successful processing
                    self.consumer.commit(msg)

                except Exception as e:
                    logger.error("message_processing_error", error=str(e))
                    # Continue processing next message
                    continue

        except KeyboardInterrupt:
            logger.info("consumer_interrupted")
        finally:
            await self.close()

    async def close(self):
        """Close consumer and Temporal client."""
        self.consumer.close()
        if self.temporal_client:
            await self.temporal_client.close()
        logger.info("consumer_closed")


# Import timedelta here to avoid circular import
from datetime import timedelta
import asyncio
if __name__ == '__main__':
    import sys
     
    instance_id = sys.argv[1] if len(sys.argv) > 1 else "1"

    print("\n ************* STARTING CONSUMER ACTION ***************\n")
    consumer = ActionConsumer(bootstrap_servers="localhost:9092", group_id="action-consumer", topics=["actions.pending"], temporal_address="localhost:7233", instance_id=instance_id, auto_offset_reset ="earliest")

    async def main():
        try:
            await consumer.consume_and_process()
        except Exception as e:
            print(f"\n ERROR in Consumer {instance_id}: {e}\n")
        finally:
            await consumer.close()

    asyncio.run(main())
