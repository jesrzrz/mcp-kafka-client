"""Authentication configuration for Kafka using SASL."""

import logging
from .config import settings

logger = logging.getLogger(__name__)


def get_kafka_config() -> dict:
    """
    Get Kafka configuration with SASL/PLAIN authentication and SSL/TLS.

    This function returns the complete Kafka configuration including:
    - Bootstrap servers
    - SASL authentication (username/password)
    - SSL/TLS certificates

    Authentication methods supported:
    - SASL/PLAIN: Simple username/password
    - SASL/SCRAM-SHA-256: Salted Challenge Response Authentication
    - SASL/SCRAM-SHA-512: Salted Challenge Response Authentication (more secure)

    Returns:
        Dictionary with Kafka configuration
    """
    config = settings.get_kafka_config()

    logger.info("Kafka configuration loaded")
    logger.info(f"Bootstrap servers: {settings.kafka_bootstrap_servers}")
    logger.info(f"Security protocol: {settings.kafka_security_protocol}")
    logger.info(f"SASL mechanism: {settings.kafka_sasl_mechanism}")
    logger.info(f"SASL username: {settings.kafka_sasl_username}")
    logger.info(f"SSL CA location: {settings.kafka_ssl_ca_location}")

    if settings.kafka_ssl_certificate_location:
        logger.info(f"SSL client cert: {settings.kafka_ssl_certificate_location}")
    if settings.kafka_ssl_key_location:
        logger.info(f"SSL client key: {settings.kafka_ssl_key_location}")

    return config


def validate_ssl_files() -> None:
    """
    Validate that SSL certificate files exist and are readable.

    Raises:
        FileNotFoundError: If required certificate files don't exist
        PermissionError: If certificate files are not readable
    """
    import os

    # Check CA certificate (required)
    if not os.path.exists(settings.kafka_ssl_ca_location):
        raise FileNotFoundError(
            f"CA certificate not found: {settings.kafka_ssl_ca_location}"
        )

    if not os.access(settings.kafka_ssl_ca_location, os.R_OK):
        raise PermissionError(
            f"CA certificate not readable: {settings.kafka_ssl_ca_location}"
        )

    logger.info("CA certificate validated successfully")

    # Check client certificate (optional)
    if settings.kafka_ssl_certificate_location:
        if not os.path.exists(settings.kafka_ssl_certificate_location):
            raise FileNotFoundError(
                f"Client certificate not found: {settings.kafka_ssl_certificate_location}"
            )

        if not os.access(settings.kafka_ssl_certificate_location, os.R_OK):
            raise PermissionError(
                f"Client certificate not readable: {settings.kafka_ssl_certificate_location}"
            )

        logger.info("Client certificate validated successfully")

    # Check client key (optional)
    if settings.kafka_ssl_key_location:
        if not os.path.exists(settings.kafka_ssl_key_location):
            raise FileNotFoundError(
                f"Client key not found: {settings.kafka_ssl_key_location}"
            )

        if not os.access(settings.kafka_ssl_key_location, os.R_OK):
            raise PermissionError(
                f"Client key not readable: {settings.kafka_ssl_key_location}"
            )

        logger.info("Client key validated successfully")
