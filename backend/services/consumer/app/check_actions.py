"""Quick script to check actions in database."""
import asyncio
import sys
from pathlib import Path

# Setup paths
sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from database import get_db, init_db
from shared.models.action import Action
from sqlalchemy import select

async def check_db():
    await init_db()
    async with get_db() as session:
        result = await session.execute(
            select(Action).order_by(Action.created_at.desc()).limit(3)
        )
        actions = result.scalars().all()

        print('\nLast 3 actions in database:')
        print('='*80)
        for action in actions:
            print(f'ID: {action.id}')
            print(f'Type: {action.action_type}')
            print(f'Target: {action.target_system}')
            print(f'Data: {action.action_data}')
            print(f'Status: {action.status}')
            print(f'Workflow ID: {action.temporal_workflow_id}')
            print(f'Created: {action.created_at}')
            print('-'*80)

if __name__ == "__main__":
    asyncio.run(check_db())
