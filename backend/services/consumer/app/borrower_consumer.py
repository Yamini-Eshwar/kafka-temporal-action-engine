"""
Kafka consumer for BorrowerCommunicationRequested events.
Consumes complex nested Avro messages and stores in PostgreSQL.
"""

import json
import asyncio
import sys
from typing import Dict, Any
from pathlib import Path
from confluent_kafka import Consumer, KafkaError
from datetime import datetime
import fastavro
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
import structlog

# Setup Python path for imports
sys.path.insert(0, str(Path(__file__).parent))
services_path = Path(__file__).parent.parent.parent
sys.path.insert(0, str(services_path))

from database import get_db, init_db, close_db
from shared.models.borrower_communication import BorrowerCommunicationRequest

logger = structlog.get_logger()


class BorrowerCommunicationConsumer:
    """Kafka consumer for borrower communication requests."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "borrower-communication-consumer",
        topics: list = None
    ):
        """Initialize consumer."""
        if topics is None:
            topics = ["borrower.communication.requested"]

        self.topics = topics

        # Consumer configuration
        self.consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'client.id': f'{group_id}-consumer',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,
            'max.poll.interval.ms': 300000,
            'session.timeout.ms': 45000,
        })

        # Load Avro schema
        schema_path = Path(__file__).parent.parent.parent / "shared" / "schemas" / "avro" / "borrower_communication.avsc"
        with open(schema_path, 'r') as f:
            self.avro_schema = fastavro.parse_schema(json.load(f))

        logger.info(
            "borrower_communication_consumer_initialized",
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            topics=topics
        )

    def _deserialize_avro(self, data: bytes) -> Dict[str, Any]:
        """Deserialize Avro message."""
        from io import BytesIO
        input_stream = BytesIO(data)
        return fastavro.schemaless_reader(input_stream, self.avro_schema)

    def _parse_timestamp(self, timestamp_str: str) -> datetime:
        """Parse ISO 8601 timestamp to datetime."""
        try:
            # Handle formats: 2025-01-15T10:30:00Z or 2025-01-15T10:30:00.123Z
            if timestamp_str.endswith('Z'):
                timestamp_str = timestamp_str[:-1] + '+00:00'
            return datetime.fromisoformat(timestamp_str)
        except Exception as e:
            logger.warning("timestamp_parse_failed", timestamp=timestamp_str, error=str(e))
            return datetime.utcnow()

    async def _store_request(self, data: Dict[str, Any]) -> str | None:
        """
        Store borrower communication request in database.

        Extracts frequently queried fields into columns, stores full payload as JSON.
        """
        async with get_db() as session:
            try:
                # Extract nested fields for database columns
                task = data['payload']['task']
                borrower = data['payload']['borrower']
                loan = data['payload']['loan']
                communication = data['payload']['communication']
                metadata = data['metadata']

                # Parse timestamps
                timestamp = self._parse_timestamp(data['timestamp'])
                requested_exec_date = None
                if task.get('requestedExecutionDate'):
                    requested_exec_date = self._parse_timestamp(task['requestedExecutionDate'])

                # Insert with idempotency check on message_id
                stmt = pg_insert(BorrowerCommunicationRequest).values(
                    # Top-level fields
                    message_id=data['messageId'],
                    correlation_id=data['correlationId'],
                    timestamp=timestamp,
                    version=data['version'],
                    priority=data['priority'],
                    retry_count=data.get('retryCount', 0),
                    max_retries=data.get('maxRetries', 3),

                    # Metadata
                    source_system=metadata['source'],
                    user_id=metadata.get('userId'),
                    tenant_id=metadata['tenantId'],
                    classification=metadata['classification'],

                    # Task fields
                    task_type=task['taskType'],
                    department=task['department'],
                    loan_id=task['loanId'],
                    batch_id=task.get('batchId'),
                    requested_execution_date=requested_exec_date,

                    # Borrower fields
                    borrower_id=borrower['borrowerId'],
                    borrower_email=borrower.get('email'),
                    borrower_first_name=borrower['firstName'],
                    borrower_last_name=borrower['lastName'],
                    borrower_language=borrower.get('language', 'EN'),

                    # Communication fields
                    template_code=communication['templateCode'],
                    allow_llm_assist=communication.get('allowLLMAssist', False),

                    # Full nested data as JSON
                    payload=data['payload'],
                    metadata_json=metadata,
                    security=data.get('security'),

                    # Status
                    status='pending'
                ).on_conflict_do_nothing(
                    index_elements=['message_id']
                ).returning(BorrowerCommunicationRequest.id)

                result = await session.execute(stmt)
                await session.commit()

                row = result.first()
                if row:
                    request_id = str(row[0])
                    logger.info(
                        "borrower_communication_stored",
                        request_id=request_id,
                        message_id=data['messageId'],
                        task_type=task['taskType'],
                        loan_id=task['loanId'],
                        borrower_id=borrower['borrowerId']
                    )
                    return request_id
                else:
                    logger.info(
                        "duplicate_message_skipped",
                        message_id=data['messageId']
                    )
                    return None

            except Exception as e:
                logger.error(
                    "database_store_failed",
                    message_id=data.get('messageId'),
                    error=str(e)
                )
                raise

    async def consume_and_store(self):
        """Consume messages and store in database."""
        self.consumer.subscribe(self.topics)

        print("\n" + "="*70)
        print("BORROWER COMMUNICATION CONSUMER - Started")
        print("="*70 + "\n")
        print("Topics:", self.topics)
        print("Bootstrap servers: localhost:9092")
        print("Database: PostgreSQL (liveggage)")
        print("Table: borrower_communication_requests")
        print("\nWaiting for messages...")
        print("\nPress Ctrl+C to stop\n")
        print("-"*70 + "\n")

        message_count = 0

        try:
            while True:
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
                data = self._deserialize_avro(msg.value())
                message_count += 1

                print(f"MESSAGE #{message_count} RECEIVED")
                print(f"   Message ID: {data['messageId']}")
                print(f"   Correlation ID: {data['correlationId']}")
                print(f"   Priority: {data['priority']}")
                print(f"   Task Type: {data['payload']['task']['taskType']}")
                print(f"   Department: {data['payload']['task']['department']}")
                print(f"   Loan ID: {data['payload']['task']['loanId']}")
                print(f"   Borrower: {data['payload']['borrower']['firstName']} {data['payload']['borrower']['lastName']} ({data['payload']['borrower']['borrowerId']})")
                print(f"   Email: {data['payload']['borrower'].get('email', 'N/A')}")
                print(f"   Template: {data['payload']['communication']['templateCode']}")
                print(f"   Channels: {', '.join(data['payload']['delivery']['channels'])}")
                print(f"   Partition: {msg.partition()}, Offset: {msg.offset()}")

                # Store in database
                request_id = await self._store_request(data)

                if request_id:
                    print(f"   DATABASE: Stored successfully (ID: {request_id})")
                else:
                    print(f"   DATABASE: Duplicate (skipped)")

                print()

                # Commit offset after successful processing
                self.consumer.commit(msg)

                logger.info(
                    "message_processed",
                    message_id=data['messageId'],
                    stored=bool(request_id)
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
    print("\n***** BORROWER COMMUNICATION CONSUMER *****\n")

    # Initialize database
    try:
        await init_db()
        print("Database initialized successfully\n")
    except Exception as e:
        print(f"ERROR: Database initialization failed: {e}\n")
        return

    # Create and run consumer
    consumer = BorrowerCommunicationConsumer(
        bootstrap_servers="localhost:9092",
        group_id="borrower-communication-consumer",
        topics=["borrower.communication.requested"]
    )

    try:
        await consumer.consume_and_store()
    finally:
        await close_db()


if __name__ == "__main__":
    asyncio.run(main())
