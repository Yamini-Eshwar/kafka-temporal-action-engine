# Comparison Summary: Simple Action vs Borrower Communication

## 📊 Quick Reference Guide for Beginners

---

## System Comparison

| Aspect | Old System (Action) | New System (BorrowerCommunication) |
|--------|--------------------|------------------------------------|
| **Schema File** | `action.avsc` | `borrower_communication.avsc` |
| **Kafka Topic** | `actions.pending` | `borrower.communication.requested` |
| **Publisher File** | `publisher.py` | `borrower_publisher.py` |
| **Consumer File** | `consumer.py` | `borrower_consumer.py` |
| **Database Table** | `actions` | `borrower_communication_requests` |
| **Database Model** | `shared/models/action.py` | `shared/models/borrower_communication.py` |
| **Complexity** | Simple (flat structure) | Complex (nested structure) |
| **Field Validation** | Flexible | Strict (required fields, enums) |

---

## Message Structure Comparison

### Old System (Simple)

```json
{
  "id": "uuid",
  "action_type": "WELCOME_LETTER",
  "target_system": "lob",
  "action_data": {
    "loan_id": "123",
    "email": "test@example.com"
  },
  "metadata": {
    "tenant_id": "tenant_1"
  },
  "idempotency_key": "hash...",
  "workflow_id": null,
  "timestamp": 1234567890
}
```

**Characteristics:**
- ✅ Only 8 fields total
- ✅ `action_data` can contain ANY key-value pairs
- ✅ No strict validation
- ✅ Easy to use, flexible

**Use Cases:**
- Quick prototyping
- Simple notifications
- Internal events

---

### New System (Complex)

```json
{
  "messageId": "uuid",
  "correlationId": "uuid",
  "timestamp": "2025-01-15T10:30:00Z",
  "version": "1.1",
  "priority": "HIGH",
  "retryCount": 0,
  "maxRetries": 3,
  "metadata": {
    "source": "VAIDA",
    "userId": "user_123",
    "tenantId": "tenant_1",
    "classification": "PII"
  },
  "payload": {
    "task": {
      "taskType": "WELCOME_LETTER",
      "department": "loan_boarding",
      "loanId": "L-12345",
      "batchId": null,
      "requestedExecutionDate": null
    },
    "loan": {
      "boardingDate": "2025-01-01",
      "daysPastDue": null,
      "lateChargeAssessed": null,
      "lateChargeAmount": null,
      "breachFlag": null
    },
    "borrower": {
      "borrowerId": "B-67890",
      "firstName": "John",
      "lastName": "Doe",
      "language": "EN",
      "email": "john.doe@example.com",
      "addressLine1": "123 Main St",
      "city": "New York",
      "state": "NY",
      "zip": "10001"
    },
    "communication": {
      "templateCode": "WEL-001",
      "allowLLMAssist": false
    },
    "regulatory": {
      "regulationCodes": ["TILA", "RESPA"]
    },
    "delivery": {
      "channels": ["MAIL", "EMAIL"]
    },
    "audit": {
      "businessReason": "New loan boarding"
    }
  },
  "security": {
    "encryptionMethod": "AES-256-GCM",
    "keyId": "key-123",
    "signature": "abc123..."
  }
}
```

**Characteristics:**
- ⚠️ 50+ fields total
- ⚠️ Strict nested structure
- ⚠️ Required fields must be present
- ⚠️ Enum validation (priority, taskType, etc.)
- ✅ Complete borrower/loan context
- ✅ Compliance ready (regulatory, audit)
- ✅ Production-grade

**Use Cases:**
- Borrower communications (letters, emails, SMS)
- Regulatory compliance
- Audit trails
- Production systems

---

## Code Changes Required

### 1. Database Model

#### Old (action.py)
```python
class Action(Base):
    __tablename__ = "actions"

    id = Column(PG_UUID, primary_key=True)
    action_type = Column(String(100))
    target_system = Column(String(100))
    action_data = Column(JSONB)  # Everything goes here
    status = Column(String(50))
    created_at = Column(DateTime)
```

#### New (borrower_communication.py)
```python
class BorrowerCommunicationRequest(Base):
    __tablename__ = "borrower_communication_requests"

    id = Column(PG_UUID, primary_key=True)

    # Extracted fields for fast queries
    message_id = Column(String(255), unique=True, index=True)
    priority = Column(String(20), index=True)
    task_type = Column(String(100), index=True)
    department = Column(String(100), index=True)
    loan_id = Column(String(255), index=True)
    borrower_id = Column(String(255), index=True)
    borrower_email = Column(String(255), index=True)
    template_code = Column(String(100), index=True)

    # Full nested data
    payload = Column(JSONB)
    metadata_json = Column("metadata", JSONB)
    security = Column(JSONB)

    status = Column(String(50))
    created_at = Column(DateTime)
```

**Key Difference:**
- ❌ Old: Everything in one JSONB column
- ✅ New: Frequently queried fields as indexed columns + full payload in JSONB

**Benefit:** Faster queries while maintaining flexibility

---

### 2. Publisher Code

#### Old Publisher Function
```python
await publisher.publish_action(
    action_type="WELCOME_LETTER",
    target_system="lob",
    action_data={
        "loan_id": "123",
        "email": "test@example.com"
    },
    metadata={"tenant_id": "tenant_1"}
)
```

#### New Publisher Function
```python
await publisher.publish_borrower_communication(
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
    business_reason="New loan boarding",
    priority="HIGH"
)
```

**Key Difference:**
- ❌ Old: 4 simple parameters
- ✅ New: 10+ detailed parameters with nested objects

---

### 3. Consumer Code

#### Old Consumer Storage
```python
stmt = pg_insert(Action).values(
    id=data['id'],
    action_type=data['action_type'],
    target_system=data['target_system'],
    action_data=data['action_data']  # Store everything here
)
```

#### New Consumer Storage
```python
# Extract nested fields
task = data['payload']['task']
borrower = data['payload']['borrower']
loan = data['payload']['loan']

stmt = pg_insert(BorrowerCommunicationRequest).values(
    message_id=data['messageId'],
    priority=data['priority'],
    task_type=task['taskType'],
    department=task['department'],
    loan_id=task['loanId'],
    borrower_id=borrower['borrowerId'],
    borrower_email=borrower.get('email'),
    borrower_first_name=borrower['firstName'],
    template_code=data['payload']['communication']['templateCode'],
    # ... extract many more fields
    payload=data['payload']  # Store full nested data
)
```

**Key Difference:**
- ❌ Old: Simple direct mapping
- ✅ New: Extract nested fields + store full payload

---

## File Location Reference

### Files You DON'T Need to Change (Already Exist)

| File | Path | Purpose |
|------|------|---------|
| Avro Schema | `backend/services/shared/schemas/avro/borrower_communication.avsc` | Defines message structure |
| Docker Compose | `docker-compose.yml` | Infrastructure setup |

### Files You CREATED (New Files)

| File | Path | Purpose |
|------|------|---------|
| Database Model | `backend/services/shared/models/borrower_communication.py` | New table definition |
| Publisher | `backend/services/publisher/app/borrower_publisher.py` | Publish complex messages |
| Consumer | `backend/services/consumer/app/borrower_consumer.py` | Consume and store complex messages |
| Migration | `backend/services/consumer/app/create_borrower_table.py` | Create database table |

### Files That Still Work (Old System)

| File | Path | Purpose |
|------|------|---------|
| Old Schema | `backend/services/shared/schemas/avro/action.avsc` | Simple action schema |
| Old Model | `backend/services/shared/models/action.py` | Simple action table |
| Old Publisher | `backend/services/publisher/app/publisher.py` | Publish simple actions |
| Old Consumer | `backend/services/consumer/app/consumer.py` | Consume simple actions |

**Both systems can run in parallel!**

---

## Running Both Systems in Parallel

### Old System
```bash
# Terminal 1: Old Consumer
cd backend/services/consumer/app
python run_consumer_with_db.py

# Terminal 2: Old Publisher
cd backend/services/publisher/app
python publisher.py
```

### New System
```bash
# Terminal 1: New Consumer
cd backend/services/consumer/app
python borrower_consumer.py

# Terminal 2: New Publisher
cd backend/services/publisher/app
python borrower_publisher.py
```

**Result:**
- Two separate Kafka topics
- Two separate database tables
- No conflicts!

---

## When to Use Each System

### Use Old System (Simple Actions) When:
- ✅ Prototyping new features
- ✅ Internal system notifications
- ✅ Simple event logging
- ✅ Flexibility more important than structure

### Use New System (Borrower Communications) When:
- ✅ Customer-facing communications
- ✅ Regulatory compliance required
- ✅ Need detailed audit trails
- ✅ Production-grade reliability needed
- ✅ Complex queries on nested data

---

## Testing Checklist

### Old System ✅ (Already Working)
- [x] Kafka running
- [x] Published simple action
- [x] Consumer received message
- [x] Data in `actions` table
- [x] Viewed in pgAdmin

### New System 🎯 (Test Now!)
- [ ] Create `borrower_communication_requests` table
- [ ] Start new consumer
- [ ] Publish borrower communication
- [ ] Consumer receives message
- [ ] Data in new table
- [ ] View in pgAdmin
- [ ] Query nested JSON fields

---

## Quick Command Reference

```bash
# Create new table
python create_borrower_table.py

# Start new consumer
python borrower_consumer.py

# Publish test messages
python borrower_publisher.py

# View in pgAdmin
# Right-click borrower_communication_requests → View/Edit Data → All Rows
```

---

## Summary

**You now have TWO complete systems:**

1. **Simple Action System** (Old)
   - Topic: `actions.pending`
   - Table: `actions`
   - Use for: Internal events, prototyping

2. **Borrower Communication System** (New)
   - Topic: `borrower.communication.requested`
   - Table: `borrower_communication_requests`
   - Use for: Customer communications, production

**Both can run simultaneously without conflicts!** 🎉

---

## Next Steps

1. Read `MIGRATION_GUIDE.md` for detailed explanation
2. Follow `QUICKSTART_BORROWER_COMMUNICATION.md` for step-by-step testing
3. Test publishing and consuming borrower communications
4. Explore querying the nested JSON data in pgAdmin
5. Customize test data for your use cases

**Good luck with your testing! You're doing great!** 🚀
