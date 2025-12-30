"""
Database migration script to create borrower_communication_requests table.

Run this BEFORE starting the borrower_consumer.py
"""

import asyncio
import sys
from pathlib import Path

# Setup Python path
sys.path.insert(0, str(Path(__file__).parent))
services_path = Path(__file__).parent.parent.parent
sys.path.insert(0, str(services_path))

from database import engine, init_db
from shared.models.borrower_communication import Base, BorrowerCommunicationRequest


async def create_tables():
    """Create all tables defined in the models."""
    print("\n" + "="*70)
    print("DATABASE MIGRATION - Creating borrower_communication_requests table")
    print("="*70 + "\n")

    try:
        # Initialize database connection
        await init_db()
        print("Connected to database successfully\n")

        # Create all tables
        async with engine.begin() as conn:
            # Create tables
            await conn.run_sync(Base.metadata.create_all)

        print("SUCCESS! Table created:")
        print("   - borrower_communication_requests")
        print("\nTable structure:")
        print("   Columns:")
        print("      - id (UUID, Primary Key)")
        print("      - message_id (String, Unique, Indexed)")
        print("      - correlation_id (String, Indexed)")
        print("      - priority (String, Indexed)")
        print("      - task_type (String, Indexed)")
        print("      - department (String, Indexed)")
        print("      - loan_id (String, Indexed)")
        print("      - borrower_id (String, Indexed)")
        print("      - borrower_email (String, Indexed)")
        print("      - template_code (String, Indexed)")
        print("      - payload (JSONB)")
        print("      - metadata (JSONB)")
        print("      - security (JSONB)")
        print("      - status (String, Indexed)")
        print("      - created_at, updated_at (Timestamps)")
        print("\n   Indexes:")
        print("      - idx_bcr_status_priority_created (status, priority, created_at)")
        print("      - idx_bcr_tenant_task_type (tenant_id, task_type)")
        print("      - idx_bcr_loan_id_created (loan_id, created_at)")
        print("      - idx_bcr_borrower_id_created (borrower_id, created_at)")
        print("      - idx_bcr_department_status (department, status)")
        print("\n" + "="*70)
        print("Migration completed successfully!")
        print("="*70 + "\n")

    except Exception as e:
        print(f"ERROR: Migration failed: {e}")
        import traceback
        traceback.print_exc()


async def verify_table():
    """Verify table was created by querying it."""
    from database import get_db
    from sqlalchemy import text

    print("\nVerifying table creation...\n")

    try:
        async with get_db() as session:
            # Check if table exists
            result = await session.execute(
                text("""
                    SELECT table_name, column_name, data_type
                    FROM information_schema.columns
                    WHERE table_name = 'borrower_communication_requests'
                    ORDER BY ordinal_position
                """)
            )
            rows = result.fetchall()

            if rows:
                print(f"Table verified! Found {len(rows)} columns:")
                for row in rows[:5]:  # Show first 5 columns
                    print(f"   - {row[1]}: {row[2]}")
                print(f"   ... and {len(rows) - 5} more columns\n")
            else:
                print("WARNING: Table not found in database schema\n")

    except Exception as e:
        print(f"Verification error: {e}\n")


if __name__ == "__main__":
    async def main():
        await create_tables()
        await verify_table()

    asyncio.run(main())
