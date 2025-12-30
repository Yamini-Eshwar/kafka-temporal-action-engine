"""
Kafka Publisher for BorrowerCommunicationRequested events.
Publishes complex nested Avro messages for borrower communications.
"""

import json
import hashlib
import uuid
from typing import Dict, Any, List
from datetime import datetime
from confluent_kafka import Producer, KafkaException
import fastavro
from pathlib import Path
import structlog

logger = structlog.get_logger()


class BorrowerCommunicationPublisher:
    """Publisher for borrower communication requests to Kafka with Avro serialization."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str = "borrower.communication.requested"
    ):
        """
        Initialize Borrower Communication Publisher.

        Args:
            bootstrap_servers: Kafka bootstrap servers
            topic: Kafka topic for borrower communications
        """
        self.topic = topic

        # Producer configuration
        self.producer = Producer({
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'borrower-communication-publisher',
            'enable.idempotence': True,
            'acks': 'all',
            'compression.type': 'gzip',
            'max.in.flight.requests.per.connection': 5,
            'retries': 2147483647,
            'request.timeout.ms': 30000,
            'delivery.timeout.ms': 120000,
        })

        # Load Avro schema for BorrowerCommunicationRequested
        schema_path = Path(__file__).parent.parent.parent / "shared" / "schemas" / "avro" / "borrower_communication.avsc"
        with open(schema_path, 'r') as f:
            self.avro_schema = fastavro.parse_schema(json.load(f))

        logger.info(
            "borrower_communication_publisher_initialized",
            topic=topic,
            bootstrap_servers=bootstrap_servers,
            schema_loaded=True
        )

    def _generate_idempotency_key(self, message_data: Dict[str, Any]) -> str:
        """
        Generate deterministic idempotency key based on message content.

        Args:
            message_data: Message data dictionary

        Returns:
            SHA-256 hash as idempotency key
        """
        # Use messageId + correlationId + loan_id for uniqueness
        content = f"{message_data['messageId']}:{message_data['correlationId']}:{message_data['payload']['task']['loanId']}"
        return hashlib.sha256(content.encode()).hexdigest()

    def _serialize_avro(self, message_data: Dict[str, Any]) -> bytes:
        """
        Serialize message using Avro schema.

        Args:
            message_data: Message data dictionary

        Returns:
            Serialized bytes
        """
        from io import BytesIO
        output = BytesIO()
        fastavro.schemaless_writer(output, self.avro_schema, message_data)
        return output.getvalue()

    def _delivery_callback(self, err, msg):
        """Kafka delivery callback."""
        if err:
            logger.error(
                "message_delivery_failed",
                error=str(err),
                topic=msg.topic() if msg else None
            )
        else:
            logger.info(
                "message_delivered",
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset()
            )

    async def publish_borrower_communication(
        self,
        task_type: str,
        department: str,
        loan_id: str,
        borrower: Dict[str, Any],
        loan: Dict[str, Any],
        communication: Dict[str, Any],
        regulatory_codes: List[str],
        delivery_channels: List[str],
        business_reason: str,
        priority: str = "NORMAL",
        metadata: Dict[str, Any] | None = None,
        batch_id: str | None = None,
        requested_execution_date: str | None = None,
        security: Dict[str, Any] | None = None
    ) -> str:
        """
        Publish borrower communication request to Kafka.

        Args:
            task_type: Type of task (e.g., WELCOME_LETTER, DELINQUENCY_NOTICE)
            department: Department (loan_boarding, loan_admin, etc.)
            loan_id: Loan identifier
            borrower: Borrower information dict with keys:
                - borrowerId (required)
                - firstName (required)
                - lastName (required)
                - language (optional, default: EN)
                - email (optional)
                - addressLine1 (optional)
                - city (optional)
                - state (optional)
                - zip (optional)
            loan: Loan information dict with keys:
                - boardingDate (optional)
                - daysPastDue (optional)
                - lateChargeAssessed (optional)
                - lateChargeAmount (optional)
                - breachFlag (optional)
            communication: Communication preferences dict with keys:
                - templateCode (required)
                - allowLLMAssist (optional, default: false)
            regulatory_codes: List of regulation codes (e.g., ["TILA", "RESPA"])
            delivery_channels: List of delivery channels (e.g., ["MAIL", "EMAIL"])
            business_reason: Audit business reason
            priority: Message priority (HIGH, NORMAL, LOW)
            metadata: Optional metadata with source, userId, tenantId, classification
            batch_id: Optional batch identifier
            requested_execution_date: Optional ISO 8601 execution date
            security: Optional security fields (encryptionMethod, keyId, signature)

        Returns:
            message_id: UUID of the created message

        Example:
            message_id = await publisher.publish_borrower_communication(
                task_type="WELCOME_LETTER",
                department="loan_boarding",
                loan_id="L-12345",
                borrower={
                    "borrowerId": "B-67890",
                    "firstName": "John",
                    "lastName": "Doe",
                    "email": "john.doe@example.com",
                    "addressLine1": "123 Main St",
                    "city": "New York",
                    "state": "NY",
                    "zip": "10001"
                },
                loan={"boardingDate": "2025-01-01"},
                communication={"templateCode": "WEL-001"},
                regulatory_codes=["TILA", "RESPA"],
                delivery_channels=["MAIL", "EMAIL"],
                business_reason="New loan boarding",
                priority="HIGH"
            )
        """
        # Generate IDs
        message_id = str(uuid.uuid4())
        correlation_id = str(uuid.uuid4())
        timestamp = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

        # Default metadata
        if metadata is None:
            metadata = {
                "source": "VAIDA",
                "userId": None,
                "tenantId": "default",
                "classification": "PII"
            }

        # Default security
        if security is None:
            security = {
                "encryptionMethod": "AES-256-GCM",
                "keyId": "default-key",
                "signature": hashlib.sha256(f"{message_id}:{correlation_id}".encode()).hexdigest()
            }

        # Build complete message following BorrowerCommunicationRequested schema
        message = {
            "messageId": message_id,
            "correlationId": correlation_id,
            "timestamp": timestamp,
            "version": "1.1",
            "priority": priority,
            "retryCount": 0,
            "maxRetries": 3,
            "metadata": {
                "source": metadata.get("source", "VAIDA"),
                "userId": metadata.get("userId"),
                "tenantId": metadata.get("tenantId", "default"),
                "classification": metadata.get("classification", "PII")
            },
            "payload": {
                "task": {
                    "taskType": task_type,
                    "department": department,
                    "loanId": loan_id,
                    "batchId": batch_id,
                    "requestedExecutionDate": requested_execution_date
                },
                "loan": {
                    "boardingDate": loan.get("boardingDate"),
                    "daysPastDue": loan.get("daysPastDue"),
                    "lateChargeAssessed": loan.get("lateChargeAssessed"),
                    "lateChargeAmount": loan.get("lateChargeAmount"),
                    "breachFlag": loan.get("breachFlag")
                },
                "borrower": {
                    "borrowerId": borrower["borrowerId"],
                    "firstName": borrower["firstName"],
                    "lastName": borrower["lastName"],
                    "language": borrower.get("language", "EN"),
                    "email": borrower.get("email"),
                    "addressLine1": borrower.get("addressLine1"),
                    "city": borrower.get("city"),
                    "state": borrower.get("state"),
                    "zip": borrower.get("zip")
                },
                "communication": {
                    "templateCode": communication["templateCode"],
                    "allowLLMAssist": communication.get("allowLLMAssist", False)
                },
                "regulatory": {
                    "regulationCodes": regulatory_codes
                },
                "delivery": {
                    "channels": delivery_channels
                },
                "audit": {
                    "businessReason": business_reason
                }
            },
            "security": security
        }

        try:
            # Serialize using Avro
            serialized_value = self._serialize_avro(message)

            # Publish to Kafka (use loan_id as key for partitioning)
            self.producer.produce(
                topic=self.topic,
                key=loan_id.encode('utf-8'),
                value=serialized_value,
                on_delivery=self._delivery_callback
            )

            # Flush to ensure delivery
            self.producer.flush(timeout=10)

            logger.info(
                "borrower_communication_published",
                message_id=message_id,
                correlation_id=correlation_id,
                task_type=task_type,
                loan_id=loan_id,
                borrower_id=borrower["borrowerId"],
                priority=priority
            )

            return message_id

        except Exception as e:
            logger.error(
                "publish_failed",
                message_id=message_id,
                task_type=task_type,
                loan_id=loan_id,
                error=str(e)
            )
            raise KafkaException(f"Failed to publish borrower communication: {str(e)}")

    def close(self):
        """Close the producer and flush remaining messages."""
        remaining = self.producer.flush(timeout=30)
        if remaining > 0:
            logger.warning("producer_closed_with_pending", pending_messages=remaining)
        else:
            logger.info("borrower_communication_publisher_closed")


# ============================================================================
# TEST CODE - Run this file directly to test publishing
# ============================================================================

import asyncio

if __name__ == "__main__":
    print("\n" + "="*70)
    print("BORROWER COMMUNICATION PUBLISHER - Test Mode")
    print("="*70 + "\n")

    # Initialize publisher
    publisher = BorrowerCommunicationPublisher(
        bootstrap_servers="localhost:9092",
        topic="borrower.communication.requested"
    )

    async def main():
        """Test publishing various message types."""
        try:
            print("Publishing WELCOME_LETTER communication...\n")

            # Test Case 1: Welcome Letter for New Loan
            message_id = await publisher.publish_borrower_communication(
                task_type="WELCOME_LETTER",
                department="loan_boarding",
                loan_id="L-12345",
                borrower={
                    "borrowerId": "B-67890",
                    "firstName": "John",
                    "lastName": "Doe",
                    "email": "john.doe@example.com",
                    "addressLine1": "123 Main St",
                    "city": "New York",
                    "state": "NY",
                    "zip": "10001",
                    "language": "EN"
                },
                loan={
                    "boardingDate": "2025-01-01"
                },
                communication={
                    "templateCode": "WEL-001",
                    "allowLLMAssist": False
                },
                regulatory_codes=["TILA", "RESPA"],
                delivery_channels=["MAIL", "EMAIL"],
                business_reason="New loan boarding - welcome package",
                priority="HIGH",
                metadata={
                    "source": "VAIDA",
                    "userId": "user_123",
                    "tenantId": "tenant_001",
                    "classification": "PII"
                }
            )

            print("SUCCESS! Message published to Kafka!")
            print(f"   Message ID: {message_id}")
            print(f"   Task Type: WELCOME_LETTER")
            print(f"   Department: loan_boarding")
            print(f"   Loan ID: L-12345")
            print(f"   Borrower: John Doe (B-67890)")
            print(f"   Email: john.doe@example.com")
            print(f"   Priority: HIGH")
            print(f"   Channels: MAIL, EMAIL\n")

            print("-"*70 + "\n")
            print("Publishing DELINQUENCY_NOTICE communication...\n")

            # Test Case 2: Delinquency Notice
            message_id_2 = await publisher.publish_borrower_communication(
                task_type="DELINQUENCY_NOTICE",
                department="loss_mitigation",
                loan_id="L-54321",
                borrower={
                    "borrowerId": "B-11111",
                    "firstName": "Jane",
                    "lastName": "Smith",
                    "email": "jane.smith@example.com",
                    "addressLine1": "456 Oak Ave",
                    "city": "Los Angeles",
                    "state": "CA",
                    "zip": "90001"
                },
                loan={
                    "boardingDate": "2024-06-15",
                    "daysPastDue": 45,
                    "lateChargeAssessed": True,
                    "lateChargeAmount": 75.50,
                    "breachFlag": False
                },
                communication={
                    "templateCode": "DEL-045",
                    "allowLLMAssist": True
                },
                regulatory_codes=["FDCPA", "RESPA"],
                delivery_channels=["MAIL", "EMAIL", "SMS"],
                business_reason="45 days past due - delinquency notice",
                priority="HIGH"
            )

            print("SUCCESS! Delinquency notice published!")
            print(f"   Message ID: {message_id_2}")
            print(f"   Task Type: DELINQUENCY_NOTICE")
            print(f"   Loan ID: L-54321")
            print(f"   Borrower: Jane Smith (B-11111)")
            print(f"   Days Past Due: 45")
            print(f"   Late Charge: $75.50\n")

            print("="*70)
            print("All messages published successfully!")
            print("="*70 + "\n")

        except Exception as e:
            print(f"ERROR: {str(e)}")
            import traceback
            traceback.print_exc()
        finally:
            publisher.close()

    asyncio.run(main())
