# Migration Guide: Simple Action → BorrowerCommunicationRequested

## 📚 For Beginners: Understanding What Needs to Change

This guide will help you migrate from the simple `Action` format to the complex `BorrowerCommunicationRequested` format.

---

## 🔍 PART 1: Understanding the Difference

### Current Simple Format (action.avsc)
```json
{
  "id": "123e4567-e89b-12d3-a456-426614174000",
  "action_type": "WELCOME_LETTER",
  "target_system": "lob",
  "action_data": {
    "loan_id": "123",
    "email": "test@example.com"
  },
  "metadata": {
    "tenant_id": "tenant_1"
  }
}
```

**Characteristics:**
- ✅ Simple flat structure
- ✅ Flexible `action_data` (can put any key-value pairs)
- ✅ No strict field requirements

### New Complex Format (borrower_communication.avsc)
```json
{
  "messageId": "123e4567-e89b-12d3-a456-426614174000",
  "correlationId": "corr-123",
  "timestamp": "2025-01-15T10:30:00Z",
  "version": "1.1",
  "priority": "HIGH",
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
- ⚠️ Complex nested structure
- ⚠️ Strict field requirements (must include all required fields)
- ⚠️ Typed enums (priority must be HIGH/NORMAL/LOW)
- ⚠️ Multiple nested objects (task, loan, borrower, etc.)

---

## 📋 PART 2: What Needs to Change

### File Changes Overview

| File | Current State | Action Needed |
|------|---------------|---------------|
| `borrower_communication.avsc` | ✅ Already exists | No change needed |
| `publisher.py` | ❌ Uses simple format | Create new publisher |
| `consumer.py` | ❌ Uses simple format | Create new consumer |
| Database models | ❌ Simple action table | Create new table |

---

## 🛠️ PART 3: Step-by-Step Changes

### STEP 1: Create New Publisher for BorrowerCommunication

**Location:** `backend/services/publisher/app/borrower_publisher.py` (NEW FILE)

**What's Different:**
1. Loads `borrower_communication.avsc` instead of `action.avsc`
2. Publishes to `borrower.communication.requested` topic instead of `actions.pending`
3. Message structure follows BorrowerCommunicationRequested schema
4. Must include all required nested fields

**Key Code Changes:**

```python
# OLD publisher.py (line 51):
schema_path = Path(__file__).parent.parent.parent / "shared" / "schemas" / "avro" / "action.avsc"

# NEW borrower_publisher.py:
schema_path = Path(__file__).parent.parent.parent / "shared" / "schemas" / "avro" / "borrower_communication.avsc"
```

```python
# OLD publisher.py publish_action() - Simple structure:
action_message = {
    "id": action_id,
    "action_type": action_type,
    "action_data": {...}
}

# NEW borrower_publisher.py publish_borrower_communication() - Complex structure:
message = {
    "messageId": message_id,
    "correlationId": correlation_id,
    "priority": "HIGH",  # Must be enum value
    "payload": {
        "task": {...},      # Nested object
        "borrower": {...},  # Nested object
        "loan": {...}       # Nested object
    }
}
```

### STEP 2: Create New Consumer for BorrowerCommunication

**Location:** `backend/services/consumer/app/borrower_consumer.py` (NEW FILE)

**What's Different:**
1. Subscribes to `borrower.communication.requested` topic
2. Deserializes BorrowerCommunicationRequested schema
3. Stores in new database table `borrower_communication_requests`

**Key Code Changes:**

```python
# OLD consumer.py (line 64):
schema_path = Path(__file__).parent.parent.parent / "shared" / "schemas" / "avro" / "action.avsc"

# NEW borrower_consumer.py:
schema_path = Path(__file__).parent.parent.parent / "shared" / "schemas" / "avro" / "borrower_communication.avsc"
```

```python
# OLD consumer.py _store_action() - Simple fields:
stmt = pg_insert(Action).values(
    id=action_data['id'],
    action_type=action_data['action_type'],
    action_data=action_data['action_data']
)

# NEW borrower_consumer.py _store_request() - Complex nested fields:
stmt = pg_insert(BorrowerCommunicationRequest).values(
    message_id=data['messageId'],
    correlation_id=data['correlationId'],
    priority=data['priority'],
    task_type=data['payload']['task']['taskType'],
    loan_id=data['payload']['task']['loanId'],
    borrower_id=data['payload']['borrower']['borrowerId'],
    borrower_email=data['payload']['borrower']['email'],
    # ... extract many more fields from nested structure
    payload_json=data['payload']  # Store full payload as JSON
)
```

### STEP 3: Create New Database Model

**Location:** `backend/services/shared/models/borrower_communication.py` (NEW FILE)

**What's Different:**
1. New table structure to store complex nested data
2. Separate columns for frequently queried fields
3. JSONB column for full payload storage

**Key Structure:**

```python
class BorrowerCommunicationRequest(Base):
    """SQLAlchemy model for borrower communication requests."""
    __tablename__ = "borrower_communication_requests"

    # Top-level fields
    id = Column(PG_UUID(as_uuid=True), primary_key=True, server_default=func.uuid_generate_v4())
    message_id = Column(String(255), unique=True, nullable=False, index=True)
    correlation_id = Column(String(255), nullable=False, index=True)
    priority = Column(String(20), nullable=False)  # HIGH, NORMAL, LOW

    # Task fields (frequently queried)
    task_type = Column(String(100), nullable=False, index=True)
    department = Column(String(100), nullable=False)
    loan_id = Column(String(255), nullable=False, index=True)

    # Borrower fields (frequently queried)
    borrower_id = Column(String(255), nullable=False, index=True)
    borrower_email = Column(String(255))
    borrower_first_name = Column(String(255))
    borrower_last_name = Column(String(255))

    # Full payload as JSON (for complete data access)
    payload = Column(JSONB, nullable=False)
    metadata = Column(JSONB)
    security = Column(JSONB)

    # Audit fields
    status = Column(String(50), nullable=False, default='pending')
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())
```

---

## 🎯 PART 4: Side-by-Side Comparison

### Publishing a Message

#### OLD Way (publisher.py):
```python
action_id = await publisher.publish_action(
    action_type="WELCOME_LETTER",
    target_system="lob",
    action_data={
        "loan_id": "123",
        "email": "test@example.com"
    },
    metadata={"tenant_id": "tenant_1"}
)
```

#### NEW Way (borrower_publisher.py):
```python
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
    priority="HIGH",
    metadata={
        "source": "VAIDA",
        "tenantId": "tenant_1",
        "classification": "PII"
    }
)
```

**Notice:**
- ❌ OLD: Just 4 parameters
- ✅ NEW: Many more required parameters with nested structure

---

## 📝 PART 5: Database Query Comparison

### Querying Data

#### OLD Way (actions table):
```python
# Query by action type
actions = session.execute(
    select(Action).where(Action.action_type == "WELCOME_LETTER")
)
```

#### NEW Way (borrower_communication_requests table):
```python
# Query by task type
requests = session.execute(
    select(BorrowerCommunicationRequest)
    .where(BorrowerCommunicationRequest.task_type == "WELCOME_LETTER")
)

# Query by borrower email (now indexed!)
requests = session.execute(
    select(BorrowerCommunicationRequest)
    .where(BorrowerCommunicationRequest.borrower_email == "john.doe@example.com")
)

# Query by loan ID (now indexed!)
requests = session.execute(
    select(BorrowerCommunicationRequest)
    .where(BorrowerCommunicationRequest.loan_id == "L-12345")
)
```

**Benefits:**
- ✅ Better performance (indexed columns for common queries)
- ✅ Access nested data without JSON parsing
- ✅ Still have full payload in JSONB for complete access

---

## 🚀 PART 6: Migration Checklist

### Phase 1: Create New Code (Don't Break Existing)
- [ ] Create `borrower_publisher.py` (new publisher)
- [ ] Create `borrower_consumer.py` (new consumer)
- [ ] Create `borrower_communication.py` (new database model)
- [ ] Create database migration script

### Phase 2: Test New System
- [ ] Test new publisher publishes to new topic
- [ ] Test new consumer consumes from new topic
- [ ] Verify data stores correctly in new table
- [ ] Check pgAdmin shows new table with data

### Phase 3: Update Docker Compose (if needed)
- [ ] Add new consumer service for borrower communications
- [ ] Keep old consumer running for backward compatibility
- [ ] Both systems run in parallel

### Phase 4: Gradual Migration
- [ ] Update upstream systems to publish new format
- [ ] Monitor both old and new topics
- [ ] Eventually deprecate old format

---

## ⚠️ Common Mistakes to Avoid

### Mistake 1: Missing Required Fields
```python
# ❌ WRONG - Missing required fields
message = {
    "messageId": "123",
    "payload": {
        "borrower": {"firstName": "John"}  # Missing lastName, borrowerId, etc.
    }
}

# ✅ CORRECT - All required fields present
message = {
    "messageId": "123",
    "correlationId": "corr-123",
    "timestamp": "2025-01-15T10:30:00Z",
    "version": "1.1",
    "priority": "HIGH",
    "payload": {
        "borrower": {
            "borrowerId": "B-123",
            "firstName": "John",
            "lastName": "Doe",
            "language": "EN"
        }
    }
}
```

### Mistake 2: Wrong Enum Values
```python
# ❌ WRONG - Invalid priority
message["priority"] = "URGENT"  # Not in enum [HIGH, NORMAL, LOW]

# ✅ CORRECT
message["priority"] = "HIGH"  # Valid enum value
```

### Mistake 3: Wrong Data Types
```python
# ❌ WRONG - Priority is string, not object
message["priority"] = {"level": "HIGH"}

# ✅ CORRECT
message["priority"] = "HIGH"
```

---

## 📚 Next Steps

1. **Read this guide completely** - Understand the differences
2. **I'll create the new files for you** - borrower_publisher.py, borrower_consumer.py, etc.
3. **Test the new publisher** - Run it to publish test messages
4. **Test the new consumer** - Verify it receives and stores data
5. **Check pgAdmin** - See the new table with nested data

Ready? Let's create the new files! 🚀
