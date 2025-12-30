"""Run consumer with database support (no Temporal required)."""

import os
import sys
import json
import asyncio
from pathlib import Path
from typing import Dict, Any
from confluent_kafka import Consumer, KafkaError
import fastavro
import structlog

# Add parent directory to path to import from app package
sys.path.insert(0, str(Path(__file__).parent))

# Import database functions
from database import get_db, init_db, close_db

# Add services directory to sys.path so Python can find 'shared' package
# Path structure: app/ -> consumer/ -> services/ -> shared/
services_path = Path(__file__).parent.parent.parent
sys.path.insert(0, str(services_path))

# Now import from shared package
from shared.models.action import Action

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert

# Configure logging
structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.add_log_level,
        structlog.processors.JSONRenderer()
    ]
)

logger = structlog.get_logger()


class ActionConsumerWithDB:
    """Consumer that stores messages in database (no Temporal)."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "action-consumer-with-db",
        topics: list = None
    ):
        """Initialize consumer."""
        if topics is None:
            topics = ["actions.pending"]

        self.topics = topics

        # Consumer configuration
        self.consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'client.id': f'{group_id}-consumer',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,  # Manual commit for reliability
            'max.poll.interval.ms': 300000,
            'session.timeout.ms': 45000,
        })

        # Load Avro schema
        schema_path = Path(__file__).parent.parent.parent / "shared" / "schemas" / "avro" / "action.avsc"
        with open(schema_path, 'r') as f:
            self.avro_schema = fastavro.parse_schema(json.load(f))

        logger.info(
            "consumer_initialized",
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            topics=topics
        )

    def _deserialize_avro(self, data: bytes) -> Dict[str, Any]:
        """Deserialize Avro message."""
        from io import BytesIO
        input_stream = BytesIO(data)
        return fastavro.schemaless_reader(input_stream, self.avro_schema)

    async def _store_action(self, action_data: Dict[str, Any]) -> str | None:
        """Store action in database with idempotency."""
        async with get_db() as session:
            try:
                # Use PostgreSQL INSERT ... ON CONFLICT for idempotency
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
                        "action_stored_in_database",
                        action_id=action_id,
                        action_type=action_data['action_type'],
                        target_system=action_data['target_system']
                    )
                    return action_id
                else:
                    logger.info(
                        "duplicate_action_skipped",
                        idempotency_key=action_data['idempotency_key']
                    )
                    return None

            except Exception as e:
                logger.error(
                    "database_store_failed",
                    action_id=action_data.get('id'),
                    error=str(e)
                )
                raise

    async def consume_and_store(self):
        """Consume messages and store in database."""
        self.consumer.subscribe(self.topics)

        print("\n" + "="*70)
        print("CONSUMER WITH DATABASE - Started")
        print("="*70 + "\n")
        print("Topics:", self.topics)
        print("Bootstrap servers: localhost:9092")
        print("Database: PostgreSQL (liveggage)")
        print("\nPress Ctrl+C to stop\n")
        print("-"*70 + "\n")

        message_count = 0

        try:
            while True:
                # Poll for messages
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        logger.error("kafka_error", error=msg.error())
                        continue

                # Deserialize message
                action_data = self._deserialize_avro(msg.value())
                message_count += 1

                print(f"MESSAGE #{message_count} RECEIVED")
                print(f"   Action ID: {action_data['id']}")
                print(f"   Action Type: {action_data['action_type']}")
                print(f"   Target System: {action_data['target_system']}")
                print(f"   Partition: {msg.partition()}, Offset: {msg.offset()}")

                # Store in database
                action_id = await self._store_action(action_data)

                if action_id:
                    print(f"   DATABASE: Stored successfully")
                else:
                    print(f"   DATABASE: Duplicate (skipped)")

                print()

                # Commit offset after successful processing
                self.consumer.commit(msg)

                logger.info(
                    "message_processed",
                    action_id=action_data['id'],
                    stored=bool(action_id)
                )

        except KeyboardInterrupt:
            print("\n" + "="*70)
            print(f"Consumer stopped. Total messages: {message_count}")
            print("="*70 + "\n")
        finally:
            self.consumer.close()
            logger.info("consumer_closed", total_messages=message_count)


async def main():
    """Main entry point."""
    print("\n***** KAFKA CONSUMER WITH DATABASE *****\n")

    # Initialize database
    try:
        await init_db()
        print("Database initialized successfully\n")
    except Exception as e:
        print(f"ERROR: Database initialization failed: {e}\n")
        return

    # Create and run consumer
    consumer = ActionConsumerWithDB(bootstrap_servers="localhost:9092", group_id="action-consumer-with-db", topics=["actions.pending"])

    try:
        await consumer.consume_and_store()
    finally:
        await close_db()


if __name__ == "__main__":
    asyncio.run(main())
