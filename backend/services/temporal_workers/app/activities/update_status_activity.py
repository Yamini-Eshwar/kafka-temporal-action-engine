"""Activity for updating action status in database."""

import os
from typing import Dict, Any
from temporalio import activity
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy import update, select
from datetime import datetime
import sys
from pathlib import Path

# Add shared modules to path
sys.path.append(str(Path(__file__).parent.parent.parent.parent / "shared"))
from shared.models.action import Action


@activity.defn
async def update_action_status(
    action_id: str,
    status: str,
    result: Dict[str, Any] | None = None
) -> None:
    """
    Update action status in database.

    This activity updates the action record in PostgreSQL with the
    current workflow status.

    Args:
        action_id: Action UUID
        status: New status (processing, completed, failed)
        result: Optional result data to store in metadata

    Raises:
        Exception: If database update fails
    """
    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql+asyncpg://admin:admin123@postgres:5432/liveggage"
    )

    activity.logger.info(
        "updating_action_status",
        action_id=action_id,
        status=status,
        has_result=result is not None
    )

    try:
        engine = create_async_engine(database_url, pool_pre_ping=True)
        async_session = sessionmaker(
            engine,
            class_=AsyncSession,
            expire_on_commit=False
        )

        async with async_session() as session:
            # Build update data
            update_data = {
                'status': status,
                'updated_at': datetime.utcnow()
            }

            # Add completed_at timestamp if status is completed or failed
            if status in ['completed', 'failed']:
                update_data['completed_at'] = datetime.utcnow()

            # Store result in metadata if provided
            if result:
                # Check if result contains error
                if 'error' in result:
                    update_data['error_message'] = str(result['error'])
                else:
                    update_data['metadata'] = result

            # Update action
            stmt = (
                update(Action)
                .where(Action.id == action_id)
                .values(**update_data)
            )

            result_proxy = await session.execute(stmt)
            await session.commit()

            if result_proxy.rowcount == 0:
                activity.logger.warning(
                    "action_not_found",
                    action_id=action_id
                )
                raise Exception(f"Action not found: {action_id}")

            activity.logger.info(
                "action_status_updated",
                action_id=action_id,
                status=status
            )

        await engine.dispose()

    except Exception as e:
        activity.logger.error(
            "status_update_failed",
            action_id=action_id,
            status=status,
            error=str(e)
        )
        raise
