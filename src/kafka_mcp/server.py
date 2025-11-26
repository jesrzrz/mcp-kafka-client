"""MCP Server for Kafka operations."""

import logging
import json
from typing import Any, Optional
from datetime import datetime, date
from decimal import Decimal
from mcp.server import Server
from mcp.types import Tool, TextContent, ImageContent, EmbeddedResource
import mcp.server.stdio

from .kafka_client import KafkaClientManager
from .payload_generator import AvroPayloadGenerator

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


def json_serializer(obj: Any) -> Any:
    """
    Custom JSON serializer for objects not serializable by default json encoder.

    Handles:
    - datetime/date objects -> ISO 8601 strings
    - bytes -> hex string
    - Decimal -> float
    - sets -> lists
    """
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    elif isinstance(obj, bytes):
        return obj.hex()
    elif isinstance(obj, Decimal):
        return float(obj)
    elif isinstance(obj, set):
        return list(obj)
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")

# Initialize server
app = Server("kafka-mcp-server")

# Initialize Kafka client and payload generator
kafka_client = KafkaClientManager()
payload_generator = AvroPayloadGenerator()


@app.list_tools()
async def list_tools() -> list[Tool]:
    """List available Kafka tools."""
    return [
        Tool(
            name="list_topics",
            description="List all available Kafka topics",
            inputSchema={
                "type": "object",
                "properties": {
                    "timeout": {
                        "type": "number",
                        "description": "Timeout in seconds for the operation (default: 10.0)",
                        "default": 10.0
                    }
                },
            },
        ),
        Tool(
            name="get_topic_schema",
            description="Get the Avro schema for a Kafka topic from Schema Registry",
            inputSchema={
                "type": "object",
                "properties": {
                    "topic": {
                        "type": "string",
                        "description": "Name of the Kafka topic"
                    },
                    "is_key": {
                        "type": "boolean",
                        "description": "If true, get key schema; otherwise get value schema (default: false)",
                        "default": False
                    }
                },
                "required": ["topic"],
            },
        ),
        Tool(
            name="generate_payload",
            description="Generate a sample payload based on topic's Avro schema",
            inputSchema={
                "type": "object",
                "properties": {
                    "topic": {
                        "type": "string",
                        "description": "Name of the Kafka topic"
                    },
                    "custom_values": {
                        "type": "object",
                        "description": "Optional custom values for specific fields (JSON object)",
                    },
                    "count": {
                        "type": "number",
                        "description": "Number of payloads to generate (default: 1)",
                        "default": 1
                    },
                    "is_key": {
                        "type": "boolean",
                        "description": "If true, generate for key schema; otherwise for value schema (default: false)",
                        "default": False
                    }
                },
                "required": ["topic"],
            },
        ),
        Tool(
            name="produce_message",
            description="Produce a message to a Kafka topic with Avro serialization",
            inputSchema={
                "type": "object",
                "properties": {
                    "topic": {
                        "type": "string",
                        "description": "Name of the Kafka topic"
                    },
                    "value": {
                        "type": "object",
                        "description": "Message value as JSON object"
                    },
                    "key": {
                        "description": "Optional message key as JSON object or string",
                        "oneOf": [
                            {"type": "object"},
                            {"type": "string"}
                        ]
                    },
                    "schema": {
                        "type": "string",
                        "description": "Optional Avro schema JSON string (will fetch from registry if not provided)"
                    },
                    "key_schema": {
                        "type": "string",
                        "description": "Optional Avro schema JSON string for key"
                    }
                },
                "required": ["topic", "value"],
            },
        ),
        Tool(
            name="consume_messages",
            description="Consume and analyze messages from a Kafka topic",
            inputSchema={
                "type": "object",
                "properties": {
                    "topic": {
                        "type": "string",
                        "description": "Name of the Kafka topic"
                    },
                    "num_messages": {
                        "type": "number",
                        "description": "Number of messages to consume (default: 10)",
                        "default": 10
                    },
                    "from_beginning": {
                        "type": "boolean",
                        "description": "If true, start from beginning of topic (default: false)",
                        "default": False
                    },
                    "group_id": {
                        "type": "string",
                        "description": "Optional consumer group ID. If not provided, a unique group ID is generated for each request to avoid conflicts"
                    }
                },
                "required": ["topic"],
            },
        ),
        Tool(
            name="analyze_schema",
            description="Analyze an Avro schema and provide detailed information about its structure",
            inputSchema={
                "type": "object",
                "properties": {
                    "topic": {
                        "type": "string",
                        "description": "Name of the Kafka topic"
                    },
                    "is_key": {
                        "type": "boolean",
                        "description": "If true, analyze key schema; otherwise value schema (default: false)",
                        "default": False
                    }
                },
                "required": ["topic"],
            },
        ),
    ]


@app.call_tool()
async def call_tool(name: str, arguments: Any) -> list[TextContent]:
    """Handle tool calls."""
    try:
        if name == "list_topics":
            timeout = arguments.get("timeout", 10.0)
            topics = kafka_client.list_topics(timeout=timeout)

            result = {
                "success": True,
                "topic_count": len(topics),
                "topics": topics
            }

            return [
                TextContent(
                    type="text",
                    text=json.dumps(result, indent=2, default=json_serializer)
                )
            ]

        elif name == "get_topic_schema":
            topic = arguments["topic"]
            is_key = arguments.get("is_key", False)

            schema_info = kafka_client.get_topic_schema(topic, is_key=is_key)

            if schema_info:
                result = {
                    "success": True,
                    **schema_info
                }
            else:
                result = {
                    "success": False,
                    "error": f"No schema found for topic '{topic}'"
                }

            return [
                TextContent(
                    type="text",
                    text=json.dumps(result, indent=2, default=json_serializer)
                )
            ]

        elif name == "generate_payload":
            topic = arguments["topic"]
            is_key = arguments.get("is_key", False)
            custom_values = arguments.get("custom_values")
            count = arguments.get("count", 1)

            # Get schema
            schema_info = kafka_client.get_topic_schema(topic, is_key=is_key)
            if not schema_info:
                result = {
                    "success": False,
                    "error": f"No schema found for topic '{topic}'"
                }
                return [TextContent(type="text", text=json.dumps(result, indent=2, default=json_serializer))]

            # Generate payload(s)
            if count == 1:
                payload = payload_generator.generate(
                    schema_info["schema"],
                    custom_values=custom_values
                )
                result = {
                    "success": True,
                    "topic": topic,
                    "schema_id": schema_info["schema_id"],
                    "payload": payload
                }
            else:
                payloads = payload_generator.generate_batch(
                    schema_info["schema"],
                    count=count,
                    custom_values=custom_values
                )
                result = {
                    "success": True,
                    "topic": topic,
                    "schema_id": schema_info["schema_id"],
                    "count": len(payloads),
                    "payloads": payloads
                }

            return [
                TextContent(
                    type="text",
                    text=json.dumps(result, indent=2, default=json_serializer)
                )
            ]

        elif name == "produce_message":
            topic = arguments["topic"]
            value = arguments["value"]
            key = arguments.get("key")
            schema_str = arguments.get("schema")
            key_schema_str = arguments.get("key_schema")

            success = kafka_client.produce_message(
                topic=topic,
                value=value,
                key=key,
                schema_str=schema_str,
                key_schema_str=key_schema_str,
            )

            result = {
                "success": success,
                "topic": topic,
                "message": "Message produced successfully" if success else "Failed to produce message"
            }

            return [
                TextContent(
                    type="text",
                    text=json.dumps(result, indent=2, default=json_serializer)
                )
            ]

        elif name == "consume_messages":
            topic = arguments["topic"]
            num_messages = arguments.get("num_messages", 10)
            from_beginning = arguments.get("from_beginning", False)
            group_id = arguments.get("group_id")

            messages = kafka_client.consume_messages(
                topic=topic,
                num_messages=num_messages,
                from_beginning=from_beginning,
                group_id=group_id,
            )

            result = {
                "success": True,
                "topic": topic,
                "message_count": len(messages),
                "messages": messages
            }

            return [
                TextContent(
                    type="text",
                    text=json.dumps(result, indent=2, default=json_serializer)
                )
            ]

        elif name == "analyze_schema":
            topic = arguments["topic"]
            is_key = arguments.get("is_key", False)

            schema_info = kafka_client.get_topic_schema(topic, is_key=is_key)

            if not schema_info:
                result = {
                    "success": False,
                    "error": f"No schema found for topic '{topic}'"
                }
                return [TextContent(type="text", text=json.dumps(result, indent=2, default=json_serializer))]

            # Parse schema and analyze
            import avro.schema
            schema = avro.schema.parse(schema_info["schema"])

            analysis = {
                "success": True,
                "topic": topic,
                "schema_type": "key" if is_key else "value",
                "schema_id": schema_info["schema_id"],
                "version": schema_info["version"],
                "root_type": schema.type,
            }

            # Add detailed field information for records
            if schema.type == "record":
                fields_info = []
                for field in schema.fields:
                    field_info = {
                        "name": field.name,
                        "type": str(field.type),
                        "has_default": hasattr(field, "default"),
                    }
                    if hasattr(field, "doc") and field.doc:
                        field_info["documentation"] = field.doc
                    if hasattr(field, "default"):
                        field_info["default"] = field.default

                    fields_info.append(field_info)

                analysis["record_name"] = schema.name
                analysis["namespace"] = schema.namespace if hasattr(schema, "namespace") else None
                analysis["field_count"] = len(fields_info)
                analysis["fields"] = fields_info

                if hasattr(schema, "doc") and schema.doc:
                    analysis["documentation"] = schema.doc

            return [
                TextContent(
                    type="text",
                    text=json.dumps(analysis, indent=2, default=json_serializer)
                )
            ]

        else:
            result = {
                "success": False,
                "error": f"Unknown tool: {name}"
            }
            return [
                TextContent(
                    type="text",
                    text=json.dumps(result, indent=2, default=json_serializer)
                )
            ]

    except Exception as e:
        logger.error(f"Error executing tool {name}: {e}", exc_info=True)
        result = {
            "success": False,
            "error": str(e)
        }
        return [
            TextContent(
                type="text",
                text=json.dumps(result, indent=2, default=json_serializer)
            )
        ]


async def main():
    """Run the MCP server."""
    logger.info("Starting Kafka MCP Server")

    async with mcp.server.stdio.stdio_server() as (read_stream, write_stream):
        await app.run(
            read_stream,
            write_stream,
            app.create_initialization_options()
        )


if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
