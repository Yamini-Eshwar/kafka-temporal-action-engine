"""
Database connection and session management.
SQLAlchemy 2.0.45 + asyncpg best practices (December 2025).

References:
- https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html
- https://leapcell.io/blog/building-high-performance-async-apis-with-fastapi-sqlalchemy-2-0-and-asyncpg
"""

import os
from contextlib import asynccontextmanager
from typing import AsyncGenerator
from sqlalchemy.ext.asyncio import (
    create_async_engine,
    AsyncSession,
    async_sessionmaker,
    AsyncEngine
)
import structlog

logger = structlog.get_logger()

# Database URL from environment
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+asyncpg://admin:admin123@localhost:5432/liveggage"
)

# Create async engine with 2025 best practices
# Best Practice: Single engine per service, reuse across requests
engine: AsyncEngine = create_async_engine(
    DATABASE_URL,
    echo=False,  # Set to True for SQL debugging
    pool_pre_ping=True,  # Verify connections before checkout
    pool_size=10,  # Connections to maintain in pool
    max_overflow=20,  # Additional connections when pool exhausted
    pool_timeout=30,  # Seconds to wait for connection
    pool_recycle=3600,  # Recycle connections after 1 hour
    # Note: asyncpg has built-in pooling that works with AsyncEngine
    # No need for separate asyncpg pool
)

# Create async session factory
# Best Practice: Single sessionmaker, create sessions per request
AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,  # CRITICAL for async: prevents post-commit queries
    autocommit=False,
    autoflush=False,
)


@asynccontextmanager
async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """
    Get database session context manager.

    Usage:
        async with get_db() as session:
            # Use session here
            pass

    Yields:
        AsyncSession: Database session
    """
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception as e:
            await session.rollback()
            logger.error("database_session_error", error=str(e))
            raise
        finally:
            await session.close()


async def init_db():
    """Initialize database schema (for development only)."""
    from shared.models.action import Base

    async with engine.begin() as conn:
        # Create tables if they don't exist
        await conn.run_sync(Base.metadata.create_all)
        logger.info("database_initialized")


async def close_db():
    """Close database connections."""
    await engine.dispose()
    logger.info("database_closed")
