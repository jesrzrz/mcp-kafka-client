# Quick Start Guide

Quick guide to start using Kafka MCP Server in less than 5 minutes.

## 1. Quick Installation

```bash
# Clone and navigate to the directory
cd kafka-mcp-server

# Create virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

## 2. Minimum Configuration

Create a `.env` file:

```env
# Kafka (REQUIRED)
KAFKA_BOOTSTRAP_SERVERS=your-kafka-broker:9092

# Azure EntraID (REQUIRED)
AZURE_TENANT_ID=your-tenant-id
AZURE_CLIENT_ID=your-client-id
AZURE_CLIENT_SECRET=your-client-secret
AZURE_SCOPE=https://your-kafka-resource/.default

# Schema Registry (REQUIRED)
SCHEMA_REGISTRY_URL=http://your-schema-registry:8081

# Security (optional if using default values)
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=OAUTHBEARER
```

## 3. Local Testing

```bash
# Run the server
python -m kafka_mcp.server
```

If you see logs without errors, it's working! Press Ctrl+C to stop.

## 4. Integration with Claude Desktop

Edit `~/Library/Application Support/Claude/claude_desktop_config.json` (Mac) or the equivalent on your OS:

```json
{
  "mcpServers": {
    "kafka": {
      "command": "python",
      "args": ["-m", "kafka_mcp.server"],
      "cwd": "/full/path/to/kafka-mcp-server",
      "env": {
        "KAFKA_BOOTSTRAP_SERVERS": "your-kafka-broker:9092",
        "AZURE_TENANT_ID": "your-tenant-id",
        "AZURE_CLIENT_ID": "your-client-id",
        "AZURE_CLIENT_SECRET": "your-client-secret",
        "AZURE_SCOPE": "https://your-kafka-resource/.default",
        "SCHEMA_REGISTRY_URL": "http://your-schema-registry:8081"
      }
    }
  }
}
```

**Important**: Use the FULL path to the directory, not relative.

## 5. First Test in Claude

Restart Claude Desktop and try:

```
List all Kafka topics
```

If you see a list of topics, everything works! 🎉

## 6. Useful Examples

```
# View schema of a topic
"Show me the schema of the 'users' topic"

# Generate test payload
"Generate a test payload for the 'orders' topic"

# Send message
"Send this message to the 'test' topic: {\"id\": 123, \"name\": \"Test\"}"

# Read messages
"Read the last 10 messages from the 'events' topic"
```

## ⚠️ Quick Troubleshooting

### Cannot connect to Kafka

1. Verify connectivity: `telnet your-kafka-broker 9092`
2. Check Azure credentials
3. Verify OAuth scope

### Cannot find schemas

1. Verify Schema Registry URL
2. Check that the topic has a registered schema
3. Review subject format: `<topic>-value`

### Claude doesn't see the tools

1. Restart Claude Desktop completely
2. Verify the path in `cwd` (must be ABSOLUTE)
3. Check logs in Claude Desktop (Help > Logs)

## 📚 Next Step

Read the complete [README.md](README.md) to learn about all capabilities.
