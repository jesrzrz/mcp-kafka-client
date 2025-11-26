# Usage Examples

Practical examples of how to use the Kafka MCP Server with Claude.

## 📋 Table of Contents

- [Topic Exploration](#topic-exploration)
- [Working with Schemas](#working-with-schemas)
- [Payload Generation](#payload-generation)
- [Message Production](#message-production)
- [Consumption and Analysis](#consumption-and-analysis)
- [Complete Workflows](#complete-workflows)

## Topic Exploration

### List all topics

**Ask Claude:**
```
List all available topics in Kafka
```

**Expected response:**
```json
{
  "success": true,
  "topic_count": 15,
  "topics": [
    "customer-events",
    "order-created",
    "payment-processed",
    "user-registered",
    ...
  ]
}
```

### Search for specific topics

**Ask Claude:**
```
List the topics and filter only those containing "order"
```

Claude will use `list_topics` and then filter the results.

## Working with Schemas

### View schema of a topic

**Ask Claude:**
```
Show me the schema of the "user-events" topic
```

**Expected response:**
```json
{
  "success": true,
  "subject": "user-events-value",
  "schema_id": 123,
  "version": 5,
  "schema": "{\"type\":\"record\",\"name\":\"UserEvent\",...}",
  "schema_type": "AVRO"
}
```

### Analyze schema structure

**Ask Claude:**
```
Analyze the schema of the "orders" topic and explain what fields it has
```

**Expected response:**
```json
{
  "success": true,
  "topic": "orders",
  "schema_type": "value",
  "record_name": "Order",
  "field_count": 7,
  "fields": [
    {
      "name": "order_id",
      "type": "string",
      "has_default": false
    },
    {
      "name": "customer_id",
      "type": "string",
      "has_default": false
    },
    ...
  ]
}
```

Claude will also give you a natural language explanation of the structure.

### Compare key and value schemas

**Ask Claude:**
```
Compare the key and value schema of the "transactions" topic
```

Claude will call `analyze_schema` twice (once with `is_key: true` and once with `is_key: false`) and show you the differences.

## Payload Generation

### Generate a simple payload

**Ask Claude:**
```
Generate a test payload for the "users" topic
```

**Expected response:**
```json
{
  "success": true,
  "topic": "users",
  "schema_id": 456,
  "payload": {
    "id": "12345",
    "name": "Alice",
    "email": "user789@example.com",
    "created_at": 1699564800000
  }
}
```

### Generate multiple payloads

**Ask Claude:**
```
Generate 10 test payloads for the "orders" topic
```

You will receive an array with 10 different payloads.

### Generate with custom values

**Ask Claude:**
```
Generate a payload for "users" with email "john.doe@company.com" and name "John Doe"
```

**The resulting payload will include:**
```json
{
  "id": "67890",  // Auto-generated
  "name": "John Doe",  // Your value
  "email": "john.doe@company.com",  // Your value
  "created_at": 1699564800000  // Auto-generated
}
```

### Generate payloads for bulk testing

**Ask Claude:**
```
Generate 100 payloads for the "events" topic and save them to a JSON file
```

Claude will generate the payloads and create a file with all of them.

## Message Production

### Send a simple message

**Ask Claude:**
```
Send this message to the "test-events" topic:
{
  "event_id": "evt-001",
  "event_type": "click",
  "user_id": "usr-123",
  "timestamp": 1699564800000
}
```

**Expected response:**
```json
{
  "success": true,
  "topic": "test-events",
  "message": "Message produced successfully"
}
```

### Send message with key

The `key` parameter accepts both **strings** and **JSON objects**.

#### With string key

**Ask Claude:**
```
Send a message to the "user-updates" topic with key "user-123" and value {"name": "Updated Name", "email": "new@email.com"}
```

The string key will be encoded as UTF-8 bytes.

#### With JSON object key

**Ask Claude:**
```
Send a message to the "user-updates" topic with key {"user_id": "123"} and value {"name": "Updated Name", "email": "new@email.com"}
```

The JSON object key will be serialized using Avro schema (if available in Schema Registry) or as JSON string.

**Note:** Using a string key is simpler and most common for partition keys. Use JSON object keys only when your topic requires structured keys with Avro schemas.

### Workflow: Generate and send

**Ask Claude:**
```
Generate a valid payload for "orders" with customer_id "CUST-999" and total_amount 159.99, and send it to the topic
```

Claude:
1. Will call `generate_payload` with the custom values
2. Will call `produce_message` with the generated payload
3. Will confirm that it was sent

### Send multiple messages

**Ask Claude:**
```
Generate 5 test messages for "events" and send them all to the topic
```

## Consumption and Analysis

### Read latest messages

**Ask Claude:**
```
Read the last 10 messages from the "orders" topic
```

**Expected response:**
```json
{
  "success": true,
  "topic": "orders",
  "message_count": 10,
  "messages": [
    {
      "topic": "orders",
      "partition": 0,
      "offset": 12345,
      "timestamp": 1699564800000,
      "key": "order-123",
      "value": {
        "order_id": "order-123",
        "customer_id": "cust-456",
        ...
      }
    },
    ...
  ]
}
```

**Note:** Each consumption request automatically uses a unique consumer group (e.g., `kafka-mcp-consumer-a1b2c3d4`), preventing conflicts when making multiple parallel requests or subsequent reads.

### Read from the beginning

**Ask Claude:**
```
Read the first 20 messages from the "user-events" topic from the beginning
```

### Analyze patterns in messages

**Ask Claude:**
```
Read the last 100 messages from "error-logs" and tell me what are the most common errors
```

Claude will consume the messages and analyze the data to find patterns.

### Search for specific messages

**Ask Claude:**
```
Read messages from the "transactions" topic and find all those with amount greater than 1000
```

Claude will consume messages and filter based on your criteria.

### Verify sent message

**Ask Claude:**
```
I just sent a message to the "test" topic. Can you verify it's there?
```

Claude will read the most recent messages to confirm it.

## Complete Workflows

### Workflow 1: Complete testing of a topic

**Conversation with Claude:**

```
User: I need to test the "payment-events" topic

Claude: Understood. I'm going to:
1. View the topic schema
2. Generate a test payload
3. Send it
4. Verify it was received

[Executes operations]

Claude: ✅ Test completed:
- Schema analyzed: has 8 fields
- Payload generated and sent
- Message verified in the topic
```

### Workflow 2: Data debugging

**Conversation with Claude:**

```
User: The messages in "user-updates" don't seem correct

Claude: I'll investigate. Let me:
1. Analyze the schema
2. Read the last 50 messages
3. Verify they comply with the schema

[Executes analysis]

Claude: I've found that:
- 45 messages are valid
- 5 messages have the "email" field in incorrect format
- The schema requires valid email format
```

### Workflow 3: Data migration

**Conversation with Claude:**

```
User: I need to copy 100 messages from "legacy-topic" to "new-topic"

Claude: Understood. I'm going to:
1. Read 100 messages from "legacy-topic"
2. Adapt to the "new-topic" schema
3. Send them to "new-topic"

[Executes migration]

Claude: ✅ Migration completed:
- 100 messages read from legacy-topic
- Adapted to the new schema
- Sent to new-topic
- Verified in destination
```

### Workflow 4: Test data generation for development environment

**Conversation with Claude:**

```
User: I need to populate my dev environment with test data

Claude: Which topics do you need to populate and how many messages per topic?

User: "users" (50 messages), "orders" (100 messages), "events" (200 messages)

Claude: Perfect. I'm going to generate and send realistic test data.

[Generates and sends 350 messages]

Claude: ✅ Dev environment populated:
- users: 50 messages (IDs: usr-001 to usr-050)
- orders: 100 messages (distributed among the 50 users)
- events: 200 messages (clicks, pageviews, etc.)
```

### Workflow 5: Schema validation before deployment

**Conversation with Claude:**

```
User: Before deploying, I want to validate that my new schema works well

Claude: Do you have the new schema? I can:
1. Generate test payloads with the schema
2. Validate they serialize correctly
3. Send it to a test topic
4. Read it back and verify

User: [Pastes the JSON schema]

Claude: [Executes complete validation]

Claude: ✅ Schema validated:
- Generates payloads correctly
- Serializes without errors
- Can be deserialized
- Compatible with Avro
- Recommendation: OK for production
```

## Tips and Best Practices

### 1. Efficient use of custom_values

```
# Bad: Generate and then manually modify
"Generate a payload for users"
[then you edit the JSON by hand]

# Good: Specify values from the start
"Generate a payload for users with email 'test@example.com' and name 'Test User'"
```

### 2. Iterative analysis

```
# Start broad
"List all topics"

# Then specific
"Analyze the schema of 'orders'"

# Finally detailed
"Read the last 20 messages from 'orders' and tell me the average of the total_amount field"
```

### 3. Always verify

```
# After sending messages
"I just sent 10 messages to 'test'. Verify they are there"
```

### 4. Use descriptive names in testing

```
# Better for debugging
"Generate a payload for 'orders' with order_id 'TEST-ORDER-001' and customer_id 'TEST-CUSTOMER-001'"
```

## Troubleshooting with Claude

### Problem: Messages don't appear

**Conversation:**
```
User: I sent a message but I don't see it

Claude: I'll verify:
1. List topics to confirm it exists
2. Consume from the end to see recent messages
3. Consume from the beginning to see all

[Executes diagnosis]

Claude: I've found that the topic has 150 messages, but your message with order_id 'XYZ' is not there. Did you receive confirmation when you sent it?
```

### Problem: Schema error

**Conversation:**
```
User: I'm getting an error when sending messages

Claude: Let me look at the topic schema and compare it with your message.

[Analyzes]

Claude: The problem is that the "amount" field must be of type double, but you're sending a string. Here's a valid payload: [...]
```

## Conclusion

The Kafka MCP Server allows you to interact with Kafka naturally using Claude. Simply describe what you need in natural language and Claude will use the appropriate tools to help you.

Do you have a specific use case? Try it with Claude!
