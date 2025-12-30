"""Main entry point for Kafka Consumer Service."""

import os
import asyncio
import structlog

from .consumer import ActionConsumer
from .database import init_db, close_db

# Configure structured logging
structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer()
    ]
)

logger = structlog.get_logger()


async def main():
    """Main application entry point."""
    # Get configuration from environment
    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_group_id = os.getenv("KAFKA_GROUP_ID", "action-consumer-group")
    kafka_topics = os.getenv("KAFKA_TOPICS", "actions.pending").split(",")
    temporal_address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")

    logger.info(
        "consumer_service_starting",
        kafka_servers=kafka_bootstrap_servers,
        group_id=kafka_group_id,
        topics=kafka_topics,
        temporal_address=temporal_address
    )

    # Initialize database (create tables if needed)
    try:
        await init_db()
    except Exception as e:
        logger.error("database_init_failed", error=str(e))
        return

    # Create and start consumer
    consumer = ActionConsumer(
        bootstrap_servers=kafka_bootstrap_servers,
        group_id=kafka_group_id,
        topics=kafka_topics,
        temporal_address=temporal_address
    )

    try:
        await consumer.consume_and_process()
    except Exception as e:
        logger.error("consumer_failed", error=str(e))
    finally:
        await close_db()
        logger.info("consumer_service_stopped")


if __name__ == "__main__":
    asyncio.run(main())
