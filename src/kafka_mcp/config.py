"""Configuration management for Kafka MCP Server."""

from pathlib import Path
from typing import Optional
from pydantic_settings import BaseSettings, SettingsConfigDict


# Get the project root directory (two levels up from this file)
PROJECT_ROOT = Path(__file__).parent.parent.parent
ENV_FILE = PROJECT_ROOT / ".env"


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=str(ENV_FILE),
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore"
    )

    # Kafka Configuration
    kafka_bootstrap_servers: str
    kafka_security_protocol: str = "SASL_SSL"
    kafka_sasl_mechanism: str = "PLAIN"  # PLAIN, SCRAM-SHA-256, SCRAM-SHA-512

    # Kafka SASL Authentication (username and password)
    kafka_sasl_username: str
    kafka_sasl_password: str

    # Kafka SSL/TLS Configuration (certificates)
    kafka_ssl_ca_location: str  # CA Certificate (required)
    kafka_ssl_certificate_location: Optional[str] = None  # Client certificate (optional)
    kafka_ssl_key_location: Optional[str] = None  # Client private key (optional)
    kafka_ssl_key_password: Optional[str] = None  # Private key password (optional)

    # Schema Registry Configuration
    schema_registry_url: str
    schema_registry_basic_auth_user_info: Optional[str] = None

    def get_kafka_config(self) -> dict:
        """Get Kafka configuration dictionary for librdkafka.

        Note: librdkafka (used by confluent-kafka-python) does NOT support
        Java JAAS configuration. It uses native properties instead:
        - sasl.username
        - sasl.password
        """
        config = {
            "bootstrap.servers": self.kafka_bootstrap_servers,
            "security.protocol": self.kafka_security_protocol,
            "sasl.mechanism": self.kafka_sasl_mechanism,
            "sasl.username": self.kafka_sasl_username,
            "sasl.password": self.kafka_sasl_password,
        }

        # SSL/TLS Configuration
        # CA certificate is required for SSL
        if self.kafka_ssl_ca_location:
            config["ssl.ca.location"] = self.kafka_ssl_ca_location

        # Client certificate (optional, for mutual TLS)
        if self.kafka_ssl_certificate_location:
            config["ssl.certificate.location"] = self.kafka_ssl_certificate_location

        # Client private key (optional, for mutual TLS)
        if self.kafka_ssl_key_location:
            config["ssl.key.location"] = self.kafka_ssl_key_location

        # Private key password (optional)
        if self.kafka_ssl_key_password:
            config["ssl.key.password"] = self.kafka_ssl_key_password

        return config

    def get_schema_registry_config(self) -> dict:
        """Get Schema Registry configuration dictionary."""
        config = {"url": self.schema_registry_url}

        if self.schema_registry_basic_auth_user_info:
            config["basic.auth.user.info"] = self.schema_registry_basic_auth_user_info

        # Add SSL CA certificate for Schema Registry HTTPS connections
        if self.kafka_ssl_ca_location:
            config["ssl.ca.location"] = self.kafka_ssl_ca_location

        return config


# Global settings instance
settings = Settings()
