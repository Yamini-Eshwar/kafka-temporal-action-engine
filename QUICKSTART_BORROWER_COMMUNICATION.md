# Quick Start: Testing Borrower Communication System

## 🎯 Goal
Test the complete flow: Publish borrower communication → Kafka → Consumer → PostgreSQL → Verify in pgAdmin

---

## 📋 Prerequisites

Make sure these are running:
```bash
# Check Docker containers
docker ps

# You should see:
# - kafka (port 9092)
# - postgres (port 5432)
# - schema-registry (port 8081)
```

---

## 🚀 Step-by-Step Testing (For Beginners)

### STEP 1: Create the Database Table

**Location:** `backend/services/consumer/app/`

```bash
# Navigate to consumer app directory
cd backend/services/consumer/app

# Run the migration script to create the table
python create_borrower_table.py
```

**Expected Output:**
```
====================================================================
DATABASE MIGRATION - Creating borrower_communication_requests table
====================================================================

Connected to database successfully

SUCCESS! Table created:
   - borrower_communication_requests
...
====================================================================
Migration completed successfully!
====================================================================
```

**What This Does:**
- Creates a new table `borrower_communication_requests` in PostgreSQL
- Adds all necessary columns and indexes
- You only need to run this ONCE

---

### STEP 2: Start the Consumer

**Location:** `backend/services/consumer/app/`

Open a **NEW terminal window** and run:

```bash
cd backend/services/consumer/app

python borrower_consumer.py
```

**Expected Output:**
```
***** BORROWER COMMUNICATION CONSUMER *****

Database initialized successfully

====================================================================
BORROWER COMMUNICATION CONSUMER - Started
====================================================================

Topics: ['borrower.communication.requested']
Bootstrap servers: localhost:9092
Database: PostgreSQL (liveggage)
Table: borrower_communication_requests

Waiting for messages...

Press Ctrl+C to stop
```

**Keep this terminal open!** The consumer will wait for messages.

---

### STEP 3: Publish Test Messages

**Location:** `backend/services/publisher/app/`

Open **ANOTHER terminal window** and run:

```bash
cd backend/services/publisher/app

python borrower_publisher.py
```

**Expected Output:**
```
====================================================================
BORROWER COMMUNICATION PUBLISHER - Test Mode
====================================================================

Publishing WELCOME_LETTER communication...

SUCCESS! Message published to Kafka!
   Message ID: 123e4567-e89b-12d3-a456-426614174000
   Task Type: WELCOME_LETTER
   Department: loan_boarding
   Loan ID: L-12345
   Borrower: John Doe (B-67890)
   Email: john.doe@example.com
   Priority: HIGH
   Channels: MAIL, EMAIL

----------------------------------------------------------------------

Publishing DELINQUENCY_NOTICE communication...

SUCCESS! Delinquency notice published!
   Message ID: 987f6543-e21a-98b7-c654-321098765432
   Task Type: DELINQUENCY_NOTICE
   Loan ID: L-54321
   Borrower: Jane Smith (B-11111)
   Days Past Due: 45
   Late Charge: $75.50

====================================================================
All messages published successfully!
====================================================================
```

---

### STEP 4: Check the Consumer Received the Messages

**Go back to the consumer terminal** (from Step 2).

**Expected Output:**
```
MESSAGE #1 RECEIVED
   Message ID: 123e4567-e89b-12d3-a456-426614174000
   Correlation ID: abc-123-def-456
   Priority: HIGH
   Task Type: WELCOME_LETTER
   Department: loan_boarding
   Loan ID: L-12345
   Borrower: John Doe (B-67890)
   Email: john.doe@example.com
   Template: WEL-001
   Channels: MAIL, EMAIL
   Partition: 0, Offset: 0
   DATABASE: Stored successfully (ID: f47ac10b-58cc-4372-a567-0e02b2c3d479)

MESSAGE #2 RECEIVED
   Message ID: 987f6543-e21a-98b7-c654-321098765432
   Correlation ID: xyz-789-ghi-012
   Priority: HIGH
   Task Type: DELINQUENCY_NOTICE
   Department: loss_mitigation
   Loan ID: L-54321
   Borrower: Jane Smith (B-11111)
   Email: jane.smith@example.com
   Template: DEL-045
   Channels: MAIL, EMAIL, SMS
   Partition: 0, Offset: 1
   DATABASE: Stored successfully (ID: a1b2c3d4-e5f6-4789-a012-b3c4d5e6f789)
```

**Success!**
- ✅ Publisher sent messages to Kafka
- ✅ Consumer received messages from Kafka
- ✅ Consumer stored messages in PostgreSQL

---

### STEP 5: Verify Data in pgAdmin

**Open pgAdmin** (should already be configured from previous testing)

1. **Navigate to the table:**
   ```
   Servers
   └── liveggage-local
       └── Databases
           └── liveggage
               └── Schemas
                   └── public
                       └── Tables
                           └── borrower_communication_requests
   ```

2. **Right-click** on `borrower_communication_requests` → **View/Edit Data** → **All Rows**

3. **You should see 2 rows:**

   | id | message_id | priority | task_type | department | loan_id | borrower_id | borrower_email | borrower_first_name | borrower_last_name | template_code | status | created_at |
   |----|------------|----------|-----------|------------|---------|-------------|----------------|---------------------|--------------------|--------------|----|------------|
   | f47a... | 123e4567... | HIGH | WELCOME_LETTER | loan_boarding | L-12345 | B-67890 | john.doe@example.com | John | Doe | WEL-001 | pending | 2025-01-15... |
   | a1b2... | 987f6543... | HIGH | DELINQUENCY_NOTICE | loss_mitigation | L-54321 | B-11111 | jane.smith@example.com | Jane | Smith | DEL-045 | pending | 2025-01-15... |

4. **Click on the `payload` column** to see the full nested JSON:
   ```json
   {
     "task": {
       "taskType": "WELCOME_LETTER",
       "department": "loan_boarding",
       "loanId": "L-12345",
       ...
     },
     "borrower": {
       "borrowerId": "B-67890",
       "firstName": "John",
       "lastName": "Doe",
       ...
     },
     "loan": {
       "boardingDate": "2025-01-01",
       ...
     },
     "communication": {...},
     "regulatory": {...},
     "delivery": {...},
     "audit": {...}
   }
   ```

**Success!** You can see:
- ✅ Frequently queried fields as separate columns (fast queries)
- ✅ Complete nested data in the `payload` JSONB column

---

## 🎓 Understanding What You Just Did

### Old System (Simple Actions)
- Published simple action: `{action_type: "WELCOME_LETTER", action_data: {...}}`
- Stored in `actions` table
- Limited structure

### New System (Borrower Communications)
- Published complex nested message with borrower, loan, task, communication details
- Stored in `borrower_communication_requests` table
- Rich structure with indexed fields for fast queries

---

## 🔍 Querying the Data

### Example Queries in pgAdmin

```sql
-- Find all welcome letters
SELECT * FROM borrower_communication_requests
WHERE task_type = 'WELCOME_LETTER';

-- Find all communications for a specific borrower
SELECT * FROM borrower_communication_requests
WHERE borrower_email = 'john.doe@example.com';

-- Find all high priority pending communications
SELECT * FROM borrower_communication_requests
WHERE priority = 'HIGH' AND status = 'pending';

-- Find communications by loan ID
SELECT * FROM borrower_communication_requests
WHERE loan_id = 'L-12345';

-- Get borrower details from payload
SELECT
    loan_id,
    borrower_first_name,
    borrower_last_name,
    borrower_email,
    payload->'borrower'->>'city' as city,
    payload->'borrower'->>'state' as state
FROM borrower_communication_requests
WHERE task_type = 'WELCOME_LETTER';
```

---

## 🛠️ Customizing Test Data

### How to Publish Your Own Test Message

Edit `backend/services/publisher/app/borrower_publisher.py`:

```python
# Find the main() function at the bottom of the file
# Add your custom test case:

message_id = await publisher.publish_borrower_communication(
    task_type="LATE_CHARGE_NOTICE",  # Choose from enum
    department="loan_admin",          # Choose from enum
    loan_id="YOUR-LOAN-ID",
    borrower={
        "borrowerId": "YOUR-BORROWER-ID",
        "firstName": "Your",
        "lastName": "Name",
        "email": "your.email@example.com",
        "addressLine1": "Your Address",
        "city": "Your City",
        "state": "NY",
        "zip": "10001"
    },
    loan={
        "boardingDate": "2025-01-01",
        "lateChargeAmount": 50.00
    },
    communication={
        "templateCode": "YOUR-TEMPLATE",
        "allowLLMAssist": True
    },
    regulatory_codes=["TILA"],
    delivery_channels=["EMAIL"],
    business_reason="Your reason here",
    priority="NORMAL"
)
```

### Valid Enum Values

**task_type:**
- WELCOME_LETTER
- GOODBYE_LETTER
- DELINQUENCY_NOTICE
- LATE_CHARGE_NOTICE
- ARM_RATE_RESET_NOTICE
- IRS_1098_STATEMENT
- BREACH_LETTER

**department:**
- loan_boarding
- loan_admin
- escrow
- loss_mitigation
- bankruptcy

**priority:**
- HIGH
- NORMAL
- LOW

---

## ❓ Troubleshooting

### Consumer doesn't receive messages
```bash
# Check Kafka is running
docker ps | grep kafka

# Check topic exists
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list

# You should see: borrower.communication.requested
```

### Database table not found
```bash
# Run the migration again
cd backend/services/consumer/app
python create_borrower_table.py
```

### Publisher fails with "Schema not found"
```bash
# Check the schema file exists
ls backend/services/shared/schemas/avro/borrower_communication.avsc
```

### "Module not found" errors
```bash
# Make sure you're in the correct directory
# For publisher:
cd backend/services/publisher/app

# For consumer:
cd backend/services/consumer/app
```

---

## 🎉 Success Checklist

- [ ] Created `borrower_communication_requests` table
- [ ] Started consumer successfully
- [ ] Published test messages
- [ ] Consumer received messages
- [ ] Data appears in pgAdmin
- [ ] Can query the payload JSONB column
- [ ] Understand the difference between old and new system

**Congratulations!** You've successfully set up and tested the complex borrower communication system! 🚀
