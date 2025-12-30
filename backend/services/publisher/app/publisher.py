"""Kafka Publisher for action messages with Avro serialization."""

import json
import hashlib
import uuid
from typing import Dict, Any
from datetime import datetime
from confluent_kafka import Producer, KafkaException
from confluent_kafka.serialization import SerializationContext, MessageField
import fastavro
from pathlib import Path
import structlog

logger = structlog.get_logger()


class ActionPublisher:
    """Publisher for action messages to Kafka with Avro schema support."""

    def __init__(
        self,
        bootstrap_servers: str,
        schema_registry_url: str | None = None,
        topic: str = "actions.pending"
    ):
        """
        Initialize Action Publisher.

        Args:
            bootstrap_servers: Kafka bootstrap servers
            schema_registry_url: Schema Registry URL (optional)
            topic: Kafka topic for actions
        """
        self.topic = topic
        self.schema_registry_url = schema_registry_url

        # Producer configuration with 2025 best practices
        self.producer = Producer({
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'liveggage-publisher',
            'enable.idempotence': True,  # Prevents duplicate messages
            'acks': 'all',  # Wait for all replicas
            'compression.type': 'gzip',
            'max.in.flight.requests.per.connection': 5,
            'retries': 2147483647,  # Max retries
            'request.timeout.ms': 30000,
            'delivery.timeout.ms': 120000,
        })

        # Load Avro schema
        schema_path = Path(__file__).parent.parent.parent / "shared" / "schemas" / "avro" / "action.avsc"
        with open(schema_path, 'r') as f:
            self.avro_schema = fastavro.parse_schema(json.load(f))

        logger.info(
            "publisher_initialized",
            topic=topic,
            bootstrap_servers=bootstrap_servers,
            schema_loaded=True
        )
    
    # def _select_partition_key(self, action_type: str, action_data: Dict[str, Any], target_system:str) -> str:
    #     """Decide which field should be used as kafka partition key."""

    #     if "loan_id" in action_data:
    #         return action_data["loan_id"]

        # return target_system

    def _generate_idempotency_key(self, action_data: Dict[str, Any]) -> str:
        """
        Generate deterministic idempotency key based on action content.

        Args:
            action_data: Action data dictionary

        Returns:
            SHA-256 hash as idempotency key
        """
        content = f"{action_data['action_type']}:{action_data['target_system']}:{json.dumps(action_data['action_data'], sort_keys=True)}"
        return hashlib.sha256(content.encode()).hexdigest()

    def _serialize_avro(self, action_data: Dict[str, Any]) -> bytes:
        """
        Serialize action data using Avro schema.

        Args:
            action_data: Action data dictionary

        Returns:
            Serialized bytes
        """
        from io import BytesIO
        output = BytesIO()
        fastavro.schemaless_writer(output, self.avro_schema, action_data)
        return output.getvalue()

    def _delivery_callback(self, err, msg):
        """
        Kafka delivery callback for async confirmation.

        Args:
            err: Error if delivery failed
            msg: Message that was delivered
        """
        if err:
            logger.error(
                "message_delivery_failed",
                error=str(err),
                topic=msg.topic(),
                partition=msg.partition() if msg else None
            )
        else:
            logger.info(
                "message_delivered",
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                key=msg.key().decode('utf-8') if msg.key() else None
            )

    async def publish_action(self, action_type: str, target_system: str, action_data: Dict[str, Any], metadata: Dict[str, Any] | None = None) -> str:
        """
        Publish action to Kafka with idempotency.

        Args:
            action_type: Type of action (e.g., send_welcome_letter)
            target_system: Target system (e.g., lob, sendgrid)
            action_data: Action-specific data
            metadata: Optional metadata

        Returns:
            action_id: UUID of the created action

        Raises:
            KafkaException: If publishing fails
        """
        action_id = str(uuid.uuid4())
        timestamp_ms = int(datetime.utcnow().timestamp() * 1000)

        # Prepare action message
        action_message = {
            "id": action_id,
            "action_type": action_type,
            "target_system": target_system,
            "action_data": {str(k): str(v) for k, v in action_data.items()},  # Convert to string map for Avro
            "idempotency_key": self._generate_idempotency_key({
                "action_type": action_type,
                "target_system": target_system,
                "action_data": action_data
            }),
            "workflow_id": None,
            "metadata": {str(k): str(v) for k, v in (metadata or {}).items()},
            "timestamp": timestamp_ms
        }

        try:
            # Serialize using Avro
            serialized_value = self._serialize_avro(action_message)
          
            # partition_key = self._select_partition_key(action_type, action_data, target_system)
            # Publish to Kafka
            # Use target_system as key for consistent partitioning
            self.producer.produce(
                topic=self.topic,
                # key=str(partition_key).encode('utf-8'), # ← Key determines parition
                value=serialized_value,
                on_delivery=self._delivery_callback
            )

            # Flush to ensure delivery
            self.producer.flush(timeout=10)

            logger.info(
                "action_published",
                action_id=action_id,
                action_type=action_type,
                idempotency_key=action_message["idempotency_key"]
            )

            return action_id

        except Exception as e:
            logger.error(
                "publish_failed",
                action_id=action_id,
                action_type=action_type,
                error=str(e)
            )
            raise KafkaException(f"Failed to publish action: {str(e)}")

    def close(self):
        """Close the producer and flush remaining messages."""
        remaining = self.producer.flush(timeout=30)
        if remaining > 0:
            logger.warning("producer_closed_with_pending", pending_messages=remaining)
        else:
            logger.info("publisher_closed")



import asyncio

if __name__ == "__main__":
    print("\n**********PUBLISHING EVENTS TO KAFKA****************\n")

    # Initialize the publisher with CORRECT SYNTAX (use = not :)
    # Note: schema_registry_url is optional - schema loads from local file
    publisher = ActionPublisher(bootstrap_servers="localhost:9092", schema_registry_url=None,topic="actions.pending")

    async def main():
        """Run test cases."""

        total_messages =10
        # total_partitions =3 # 3-way distribution

        try:
            for i in range(total_messages):
                # partition_key = f"key_{i % 3}";

                action_id = await publisher.publish_action(action_type="DELINQUENT_NOTICE", target_system="lob", action_data={"loan_id": str(600+i), "email": f"user{i}@gmail.com"}, metadata={"tenant_id": "tenant_5", "classification": "PII"})
                print(f"  [{i}]  Published Action--->  Action ID= {action_id} , Loan_id = {600+i}")

            print(f"SUCCESS! Event published to Kafka!")

        except Exception as e:
            print(f"ERROR: {str(e)}")
            import traceback
            traceback.print_exc()
        finally:
            publisher.close()

    asyncio.run(main())

