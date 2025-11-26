"""Generate sample payloads based on Avro schemas."""

import json
import random
import string
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from avro.schema import parse as parse_schema, Schema
import logging

logger = logging.getLogger(__name__)


class AvroPayloadGenerator:
    """Generate sample data based on Avro schemas."""

    def __init__(self):
        """Initialize the payload generator."""
        self.string_pool = [
            "test", "sample", "demo", "example", "data",
            "alpha", "beta", "gamma", "delta", "epsilon"
        ]

    def generate(self, schema_str: str, custom_values: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Generate a sample payload based on an Avro schema.

        Args:
            schema_str: Avro schema as JSON string
            custom_values: Optional dictionary of field names to custom values

        Returns:
            Generated payload as dictionary
        """
        try:
            schema = parse_schema(schema_str)
            custom_values = custom_values or {}
            payload = self._generate_from_schema(schema, custom_values)
            logger.info("Generated sample payload from schema")
            return payload
        except Exception as e:
            logger.error(f"Error generating payload: {e}")
            raise

    def _generate_from_schema(
        self,
        schema: Schema,
        custom_values: Dict[str, Any],
        field_name: Optional[str] = None
    ) -> Any:
        """
        Recursively generate data based on schema type.

        Args:
            schema: Avro schema object
            custom_values: Custom values to use for specific fields
            field_name: Current field name (for custom value lookup)

        Returns:
            Generated value matching the schema
        """
        # Check if custom value provided for this field
        if field_name and field_name in custom_values:
            return custom_values[field_name]

        schema_type = schema.type

        if schema_type == "null":
            return None

        elif schema_type == "boolean":
            return random.choice([True, False])

        elif schema_type == "int":
            return random.randint(1, 1000)

        elif schema_type == "long":
            return random.randint(1, 1000000)

        elif schema_type == "float":
            return round(random.uniform(1.0, 1000.0), 2)

        elif schema_type == "double":
            return round(random.uniform(1.0, 1000000.0), 2)

        elif schema_type == "bytes":
            return random.randbytes(16)

        elif schema_type == "string":
            return self._generate_string(field_name)

        elif schema_type == "record":
            return self._generate_record(schema, custom_values)

        elif schema_type == "enum":
            return random.choice(schema.symbols)

        elif schema_type == "array":
            return self._generate_array(schema, custom_values, field_name)

        elif schema_type == "map":
            return self._generate_map(schema, custom_values, field_name)

        elif schema_type == "union":
            return self._generate_union(schema, custom_values, field_name)

        elif schema_type == "fixed":
            return random.randbytes(schema.size)

        else:
            logger.warning(f"Unsupported schema type: {schema_type}")
            return None

    def _generate_string(self, field_name: Optional[str] = None) -> str:
        """Generate a string value, with smart defaults based on field name."""
        if not field_name:
            return random.choice(self.string_pool)

        field_lower = field_name.lower()

        # Smart string generation based on common field names
        if "email" in field_lower:
            return f"user{random.randint(1, 999)}@example.com"
        elif "name" in field_lower:
            names = ["Alice", "Bob", "Charlie", "Diana", "Eve"]
            return random.choice(names)
        elif "id" in field_lower or "uuid" in field_lower:
            return f"{random.randint(10000, 99999)}"
        elif "url" in field_lower or "uri" in field_lower:
            return f"https://example.com/{random.choice(self.string_pool)}"
        elif "phone" in field_lower:
            return f"+1{random.randint(2000000000, 9999999999)}"
        elif "date" in field_lower:
            return datetime.now(timezone.utc).date().isoformat()
        elif "time" in field_lower or "timestamp" in field_lower:
            return datetime.now(timezone.utc).isoformat()
        elif "description" in field_lower or "comment" in field_lower:
            return f"This is a sample {random.choice(self.string_pool)} description"
        elif "status" in field_lower:
            return random.choice(["active", "inactive", "pending", "completed"])
        elif "country" in field_lower:
            return random.choice(["US", "UK", "ES", "FR", "DE"])
        elif "currency" in field_lower:
            return random.choice(["USD", "EUR", "GBP", "JPY"])
        else:
            return random.choice(self.string_pool)

    def _generate_record(self, schema: Schema, custom_values: Dict[str, Any]) -> Dict[str, Any]:
        """Generate a record (object) based on schema."""
        record = {}
        for field in schema.fields:
            # Check for default value
            if hasattr(field, "default") and field.default is not None:
                record[field.name] = field.default
            else:
                record[field.name] = self._generate_from_schema(
                    field.type,
                    custom_values,
                    field.name
                )
        return record

    def _generate_array(
        self,
        schema: Schema,
        custom_values: Dict[str, Any],
        field_name: Optional[str] = None
    ) -> List[Any]:
        """Generate an array based on schema."""
        # Generate 1-5 random items
        size = random.randint(1, 5)
        return [
            self._generate_from_schema(schema.items, custom_values, field_name)
            for _ in range(size)
        ]

    def _generate_map(
        self,
        schema: Schema,
        custom_values: Dict[str, Any],
        field_name: Optional[str] = None
    ) -> Dict[str, Any]:
        """Generate a map based on schema."""
        # Generate 1-3 random key-value pairs
        size = random.randint(1, 3)
        return {
            f"key_{i}": self._generate_from_schema(schema.values, custom_values, field_name)
            for i in range(size)
        }

    def _generate_union(
        self,
        schema: Schema,
        custom_values: Dict[str, Any],
        field_name: Optional[str] = None
    ) -> Any:
        """Generate a value for a union type."""
        # Filter out null unless it's the only option
        non_null_schemas = [s for s in schema.schemas if s.type != "null"]

        if non_null_schemas:
            # Prefer non-null types
            chosen_schema = random.choice(non_null_schemas)
        else:
            # All are null
            chosen_schema = schema.schemas[0]

        return self._generate_from_schema(chosen_schema, custom_values, field_name)

    def generate_batch(
        self,
        schema_str: str,
        count: int = 10,
        custom_values: Optional[Dict[str, Any]] = None
    ) -> List[Dict[str, Any]]:
        """
        Generate multiple sample payloads.

        Args:
            schema_str: Avro schema as JSON string
            count: Number of payloads to generate
            custom_values: Optional dictionary of field names to custom values

        Returns:
            List of generated payloads
        """
        return [self.generate(schema_str, custom_values) for _ in range(count)]
