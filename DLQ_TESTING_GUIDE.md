# DLQ Implementation - Testing Guide

## 🎯 What Was Implemented

✅ Dead Letter Queue (DLQ) topic created in Kafka
✅ Main consumer updated with retry + DLQ logic
✅ DLQ consumer created to reprocess failed messages
✅ Smart error handling (transient vs permanent errors)

---

## 📋 Testing Steps

### Test 1: Normal Flow (Database UP)

**Purpose:** Verify messages are processed normally when everything works

**Steps:**

1. **Start consumer** (Terminal 1)
   ```bash
   cd C:\Users\DELL\Downloads\livegage-agent-engine\livegage-agent-engine\backend\services\consumer\app
   python consumer.py
   ```

2. **Publish message** (Terminal 2)
   ```bash
   cd C:\Users\DELL\Downloads\livegage-agent-engine\livegage-agent-engine\backend\services\publisher\app
   python publisher.py
   ```

**Expected Result:**
```
✅ Consumer receives message
✅ Stores in PostgreSQL (retry count: 0)
✅ Triggers Temporal workflow
✅ Commits Kafka offset
✅ NO messages sent to DLQ
```

---

### Test 2: Database Down (DLQ Flow)

**Purpose:** Verify messages go to DLQ when database is down

**Steps:**

1. **Stop PostgreSQL** (Terminal 3)
   ```bash
   docker stop postgres
   ```

2. **Verify PostgreSQL is stopped**
   ```bash
   docker ps | findstr postgres
   ```
   You should NOT see the `postgres` container (only `temporal-postgres`)

3. **Start consumer** (Terminal 1)
   ```bash
   cd C:\Users\DELL\Downloads\livegage-agent-engine\livegage-agent-engine\backend\services\consumer\app
   python consumer.py
   ```

4. **Publish message** (Terminal 2)
   ```bash
   cd C:\Users\DELL\Downloads\livegage-agent-engine\livegage-agent-engine\backend\services\publisher\app
   python publisher.py
   ```

**Expected Result in Terminal 1:**
```
2025-12-24 [info] message_received action_id=... action_type=WELCOME_LETTER

2025-12-24 [warning] database_connection_error_retry
                     attempt=1 max_retries=3

2025-12-24 [warning] database_connection_error_retry
                     attempt=2 max_retries=3

2025-12-24 [warning] database_connection_error_retry
                     attempt=3 max_retries=3

2025-12-24 [error] message_processing_failed_after_retries
                   error_type=OperationalError

2025-12-24 [error] message_sent_to_dlq
                   action_id=...
                   dlq_topic=actions.dlq
                   retry_count=3
```

**What Happened:**
- ✅ Consumer tried 3 times (with exponential backoff: 1s, 2s, 4s)
- ✅ All retries failed (DB is down)
- ✅ Message sent to DLQ topic
- ✅ Kafka offset committed (consumer continues processing)

5. **Verify message is in DLQ**
   ```bash
   docker exec -it kafka kafka-console-consumer \
     --bootstrap-server localhost:9092 \
     --topic actions.dlq \
     --from-beginning \
     --max-messages 1
   ```

   You should see the DLQ message with error details!

---

### Test 3: DLQ Consumer Retry (Database Still Down)

**Purpose:** Verify DLQ consumer tries to reprocess but fails when DB is down

**Steps:**

1. **Keep PostgreSQL stopped**

2. **Start DLQ consumer** (Terminal 4)
   ```bash
   cd C:\Users\DELL\Downloads\livegage-agent-engine\livegage-agent-engine\backend\services\consumer\app
   python dlq_consumer.py
   ```

**Expected Result:**
```
====================================================================
DLQ CONSUMER - Started
====================================================================

DLQ Topic: actions.dlq
Max retries per message: 5

Waiting for DLQ messages to retry...

====================================================================
DLQ MESSAGE #1 RECEIVED
====================================================================
   Original Action ID: ...
   Action Type: WELCOME_LETTER
   Error Type: OperationalError
   Error Message: could not connect to server

   🔄 Attempting to retry processing...
   ❌ FAILED - Database still unavailable
   Message remains in DLQ for next retry

   Statistics: Success: 0, Failed: 1, Total: 1
====================================================================
```

**What Happened:**
- ✅ DLQ consumer read message from DLQ
- ✅ Tried to process (insert into DB)
- ❌ Failed (DB still down)
- ✅ Did NOT commit offset (message stays in DLQ)
- ✅ Will retry again on next poll

---

### Test 4: Database Recovery (Success!)

**Purpose:** Verify DLQ consumer successfully processes when DB comes back

**Steps:**

1. **Start PostgreSQL** (Terminal 3)
   ```bash
   docker start postgres
   ```

2. **Wait 10 seconds for PostgreSQL to be ready**
   ```bash
   docker exec postgres pg_isready -U admin
   ```
   Wait until you see: `postgres:5432 - accepting connections`

3. **DLQ consumer should automatically retry** (Terminal 4)

**Expected Result:**
```
====================================================================
DLQ MESSAGE #1 RECEIVED
====================================================================
   Original Action ID: ...
   Action Type: WELCOME_LETTER

   🔄 Attempting to retry processing...
   ✅ SUCCESS - Message processed successfully!

   Statistics: Success: 1, Failed: 0, Total: 1
====================================================================
```

4. **Verify in database**
   ```bash
   cd C:\Users\DELL\Downloads\livegage-agent-engine\livegage-agent-engine\backend\services\consumer\app
   python check_actions.py
   ```

   You should see the action in the database!

**What Happened:**
- ✅ DB came back up
- ✅ DLQ consumer retried the message
- ✅ Inserted into PostgreSQL successfully
- ✅ Committed DLQ offset (message removed from DLQ)
- 🎉 ZERO MESSAGE LOSS!

---

### Test 5: Permanent Data Error

**Purpose:** Verify permanent errors don't retry endlessly

**Steps:**

1. **Publish message with invalid data** (Terminal 2)
   Create a file `test_bad_data.py`:
   ```python
   import asyncio
   from publisher import ActionPublisher

   async def main():
       publisher = ActionPublisher(
           bootstrap_servers='localhost:9092',
           topic='actions.pending'
       )

       # Publish with data that will cause integrity error
       action_id = await publisher.publish_action(
           action_type='WELCOME_LETTER',
           target_system='lob',
           action_data={
               'loan_id': 'L-99999',  # Non-existent loan
               'email': 'test@example.com' * 100  # Too long (if you have VARCHAR limit)
           }
       )

       print(f'Published: {action_id}')
       publisher.close()

   asyncio.run(main())
   ```

   Run it:
   ```bash
   python test_bad_data.py
   ```

2. **Consumer should detect permanent error immediately**

**Expected Result:**
```
2025-12-24 [error] data_error_permanent
                   error_type=DataError

2025-12-24 [error] message_sent_to_dlq
                   retry_count=0  ← No retries for permanent errors!
```

**What Happened:**
- ✅ Consumer detected permanent data error
- ✅ Did NOT retry (pointless for data errors)
- ✅ Sent directly to DLQ
- ✅ DLQ consumer will skip this (needs manual fix)

---

## 📊 Complete Flow Visualization

```
Normal Flow (DB UP):
====================
Message → Consumer → DB (success) → Commit offset → Continue
                                    ↓
                              Temporal workflow
                                    ↓
                                   ✅


DB Down Flow (with DLQ):
========================
Message → Consumer → Try DB (fail) → Retry 1 (wait 1s) → Fail
                                   → Retry 2 (wait 2s) → Fail
                                   → Retry 3 (wait 4s) → Fail
                                   → Send to DLQ ✅
                                   → Commit offset
                                   → Continue processing

DLQ Consumer Flow:
==================
DLQ Message → DLQ Consumer → Try DB → Still down? → Don't commit (retry later)
                                    → DB up? → Success! → Commit → Removed from DLQ ✅
```

---

## 🎯 Key Behaviors to Observe

### Main Consumer:
1. ✅ Retries 3 times with exponential backoff (1s, 2s, 4s)
2. ✅ Distinguishes transient (retry) vs permanent (no retry) errors
3. ✅ Sends to DLQ after max retries
4. ✅ Always commits offset (never blocks other messages)

### DLQ Consumer:
1. ✅ Reads from DLQ topic
2. ✅ Retries when DB is available
3. ✅ Skips permanent data errors
4. ✅ Only commits offset on success (failed messages stay in DLQ)

---

## 🔍 Monitoring Commands

**Check DLQ topic message count:**
```bash
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic actions.dlq
```

**Read all DLQ messages:**
```bash
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic actions.dlq \
  --from-beginning
```

**Check consumer group lag:**
```bash
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group action-consumer
```

---

## ✅ Success Criteria

After testing, you should observe:

1. ✅ Normal messages process successfully
2. ✅ DB down → Messages go to DLQ after 3 retries
3. ✅ DLQ consumer retries when DB recovers
4. ✅ No message loss (all messages either in DB or DLQ)
5. ✅ Permanent errors don't retry endlessly
6. ✅ Consumer continues processing other messages (no blocking)

---

## 🎓 What You Learned

1. **Retry Logic**: Exponential backoff for transient errors
2. **DLQ Pattern**: Failed messages stored for later retry
3. **Error Classification**: Transient vs permanent errors
4. **Guaranteed Delivery**: Kafka + DB + DLQ = zero loss
5. **Graceful Degradation**: System continues during partial failures

---

**Ready to test? Start with Test 1! 🚀**
