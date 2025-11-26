"""Tests for payload generator."""

import pytest
import json
from kafka_mcp.payload_generator import AvroPayloadGenerator


class TestAvroPayloadGenerator:
    """Test cases for Avro payload generator."""

    def setup_method(self):
        """Set up test fixtures."""
        self.generator = AvroPayloadGenerator()

    def test_generate_simple_record(self):
        """Test generating a simple record."""
        schema = {
            "type": "record",
            "name": "User",
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "name", "type": "string"},
                {"name": "age", "type": "int"}
            ]
        }
        schema_str = json.dumps(schema)

        payload = self.generator.generate(schema_str)

        assert "id" in payload
        assert "name" in payload
        assert "age" in payload
        assert isinstance(payload["id"], str)
        assert isinstance(payload["name"], str)
        assert isinstance(payload["age"], int)

    def test_generate_with_custom_values(self):
        """Test generating with custom values."""
        schema = {
            "type": "record",
            "name": "User",
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "name", "type": "string"},
                {"name": "email", "type": "string"}
            ]
        }
        schema_str = json.dumps(schema)

        custom_values = {
            "id": "123",
            "name": "John Doe"
        }

        payload = self.generator.generate(schema_str, custom_values)

        assert payload["id"] == "123"
        assert payload["name"] == "John Doe"
        assert "@" in payload["email"]  # Should auto-generate email

    def test_generate_batch(self):
        """Test generating multiple payloads."""
        schema = {
            "type": "record",
            "name": "User",
            "fields": [
                {"name": "id", "type": "string"}
            ]
        }
        schema_str = json.dumps(schema)

        payloads = self.generator.generate_batch(schema_str, count=5)

        assert len(payloads) == 5
        assert all("id" in p for p in payloads)

    def test_generate_with_optional_fields(self):
        """Test generating with optional (union) fields."""
        schema = {
            "type": "record",
            "name": "User",
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "age", "type": ["null", "int"], "default": None}
            ]
        }
        schema_str = json.dumps(schema)

        payload = self.generator.generate(schema_str)

        assert "id" in payload
        assert "age" in payload
        # Age should be either None or int (union type)

    def test_generate_enum(self):
        """Test generating enum values."""
        schema = {
            "type": "record",
            "name": "Order",
            "fields": [
                {
                    "name": "status",
                    "type": {
                        "type": "enum",
                        "name": "OrderStatus",
                        "symbols": ["PENDING", "PROCESSING", "SHIPPED"]
                    }
                }
            ]
        }
        schema_str = json.dumps(schema)

        payload = self.generator.generate(schema_str)

        assert payload["status"] in ["PENDING", "PROCESSING", "SHIPPED"]

    def test_generate_array(self):
        """Test generating array fields."""
        schema = {
            "type": "record",
            "name": "Order",
            "fields": [
                {
                    "name": "items",
                    "type": {
                        "type": "array",
                        "items": "string"
                    }
                }
            ]
        }
        schema_str = json.dumps(schema)

        payload = self.generator.generate(schema_str)

        assert "items" in payload
        assert isinstance(payload["items"], list)
        assert len(payload["items"]) > 0
        assert all(isinstance(item, str) for item in payload["items"])

    def test_smart_email_generation(self):
        """Test that email fields generate valid emails."""
        schema = {
            "type": "record",
            "name": "User",
            "fields": [
                {"name": "email", "type": "string"},
                {"name": "contact_email", "type": "string"}
            ]
        }
        schema_str = json.dumps(schema)

        payload = self.generator.generate(schema_str)

        assert "@" in payload["email"]
        assert "." in payload["email"]
        assert "@" in payload["contact_email"]

    def test_smart_id_generation(self):
        """Test that ID fields generate appropriate values."""
        schema = {
            "type": "record",
            "name": "User",
            "fields": [
                {"name": "user_id", "type": "string"},
                {"name": "transaction_id", "type": "string"}
            ]
        }
        schema_str = json.dumps(schema)

        payload = self.generator.generate(schema_str)

        # IDs should be numeric strings
        assert payload["user_id"].isdigit()
        assert payload["transaction_id"].isdigit()
