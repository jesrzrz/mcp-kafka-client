"""Kafka client for producing and consuming messages."""

import logging
import json
from typing import List, Optional, Dict, Any, Union
from confluent_kafka import Producer, Consumer, KafkaException, TopicPartition, KafkaError
from confluent_kafka.admin import AdminClient
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
import avro.schema
from .auth import get_kafka_config
from .config import settings

logger = logging.getLogger(__name__)


class KafkaClientManager:
    """Manages Kafka connections and operations."""

    def __init__(self):
        """Initialize Kafka client manager."""
        self.kafka_config = get_kafka_config()
        self.schema_registry_client = SchemaRegistryClient(
            settings.get_schema_registry_config()
        )
        logger.info("Kafka client manager initialized")

    def get_admin_client(self) -> AdminClient:
        """Get Kafka admin client."""
        return AdminClient(self.kafka_config)

    def list_topics(self, timeout: float = 10.0) -> List[str]:
        """
        List all available Kafka topics.

        Args:
            timeout: Timeout in seconds for the operation

        Returns:
            List of topic names
        """
        try:
            admin_client = self.get_admin_client()
            metadata = admin_client.list_topics(timeout=timeout)
            topics = [topic for topic in metadata.topics.keys() if not topic.startswith("__")]
            logger.info(f"Found {len(topics)} topics")
            return sorted(topics)
        except KafkaException as e:
            logger.error(f"Error listing topics: {e}")
            raise

    def get_topic_schema(self, topic: str, is_key: bool = False) -> Optional[Dict[str, Any]]:
        """
        Get the Avro schema for a topic from Schema Registry.

        Args:
            topic: Topic name
            is_key: If True, get key schema; otherwise get value schema

        Returns:
            Schema dictionary or None if not found
        """
        try:
            subject_suffix = "-key" if is_key else "-value"
            subject = f"{topic}{subject_suffix}"

            # Get latest schema version
            schema = self.schema_registry_client.get_latest_version(subject)

            logger.info(f"Retrieved schema for subject: {subject}")
            return {
                "subject": subject,
                "schema_id": schema.schema_id,
                "version": schema.version,
                "schema": schema.schema.schema_str,
                "schema_type": schema.schema.schema_type,
            }
        except Exception as e:
            logger.error(f"Error retrieving schema for {topic}: {e}")
            return None

    def get_producer(self) -> Producer:
        """
        Get a Kafka producer instance.

        Returns:
            Configured Kafka Producer
        """
        producer_config = self.kafka_config.copy()
        producer_config.update({
            "client.id": "kafka-mcp-producer",
        })
        return Producer(producer_config)

    def produce_message(
        self,
        topic: str,
        value: Dict[str, Any],
        key: Optional[Union[str, Dict[str, Any]]] = None,
        schema_str: Optional[str] = None,
        key_schema_str: Optional[str] = None,
    ) -> bool:
        """
        Produce a message to Kafka topic with Avro serialization.

        Args:
            topic: Topic name
            value: Message value as dictionary
            key: Optional message key as string or dictionary
            schema_str: Avro schema string for value
            key_schema_str: Optional Avro schema string for key

        Returns:
            True if message was produced successfully
        """
        try:
            producer = self.get_producer()

            # Get schema if not provided
            if schema_str is None:
                schema_info = self.get_topic_schema(topic, is_key=False)
                if not schema_info:
                    raise ValueError(f"No schema found for topic {topic}")
                schema_str = schema_info["schema"]

            # Create Avro serializer for value
            avro_serializer = AvroSerializer(
                self.schema_registry_client,
                schema_str,
            )

            # Serialize value
            serialized_value = avro_serializer(
                value,
                SerializationContext(topic, MessageField.VALUE)
            )

            # Handle key if provided
            serialized_key = None
            if key is not None:
                # If key is a string, encode it directly as UTF-8
                if isinstance(key, str):
                    serialized_key = key.encode('utf-8')
                    logger.info(f"Using string key: {key}")
                # If key is a dict, try to serialize with Avro schema
                else:
                    if key_schema_str is None:
                        key_schema_info = self.get_topic_schema(topic, is_key=True)
                        if key_schema_info:
                            key_schema_str = key_schema_info["schema"]

                    if key_schema_str:
                        key_serializer = AvroSerializer(
                            self.schema_registry_client,
                            key_schema_str,
                        )
                        serialized_key = key_serializer(
                            key,
                            SerializationContext(topic, MessageField.KEY)
                        )
                        logger.info(f"Using Avro-serialized key")
                    else:
                        # No schema found, encode as JSON string
                        serialized_key = json.dumps(key).encode('utf-8')
                        logger.warning(f"No key schema found, encoding key as JSON string")

            # Produce message
            producer.produce(
                topic=topic,
                key=serialized_key,
                value=serialized_value,
                on_delivery=self._delivery_callback,
            )

            producer.flush(timeout=10.0)
            logger.info(f"Message produced to topic {topic}")
            return True

        except Exception as e:
            logger.error(f"Error producing message: {e}")
            raise

    def consume_messages(
        self,
        topic: str,
        num_messages: int = 10,
        from_beginning: bool = False,
        group_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        Consume messages from a Kafka topic.

        Args:
            topic: Topic name
            num_messages: Number of messages to consume
            from_beginning: If True, start from beginning of topic
            group_id: Consumer group ID (if not provided, generates unique group per request)

        Returns:
            List of consumed messages with metadata
        """
        try:
            # Generate unique consumer group ID for each request to avoid conflicts
            import uuid
            if group_id is None:
                group_id = f"kafka-mcp-consumer-{uuid.uuid4().hex[:8]}"
                logger.info(f"Generated unique consumer group: {group_id}")

            consumer_config = self.kafka_config.copy()
            # When using assign(), we don't need a group coordinator
            # Use unique group.id to avoid conflicts between parallel requests
            consumer_config.update({
                "group.id": group_id,
                "auto.offset.reset": "earliest" if from_beginning else "latest",
                "enable.auto.commit": False,
                # Disable group coordinator to avoid authentication issues
                "enable.partition.eof": True,
            })

            consumer = Consumer(consumer_config)

            # Get schema for deserialization
            schema_info = self.get_topic_schema(topic, is_key=False)
            if not schema_info:
                logger.warning(f"No schema found for topic {topic}, will return raw bytes")
                value_deserializer = None
            else:
                value_deserializer = AvroDeserializer(
                    self.schema_registry_client,
                    schema_info["schema"],
                )

            # Get key schema if available (don't fail if not found)
            try:
                key_schema_info = self.get_topic_schema(topic, is_key=True)
                key_deserializer = None
                if key_schema_info:
                    key_deserializer = AvroDeserializer(
                        self.schema_registry_client,
                        key_schema_info["schema"],
                    )
            except Exception:
                # Key schema not found or error - this is OK, not all topics have key schemas
                key_deserializer = None
                logger.debug(f"No key schema found for topic {topic}, will decode keys as strings")

            # Use assign() instead of subscribe() to have full control over offsets
            # Get topic metadata to determine partitions
            metadata = consumer.list_topics(topic, timeout=10.0)
            if topic not in metadata.topics:
                raise ValueError(f"Topic {topic} not found")

            partitions = metadata.topics[topic].partitions
            topic_partitions = [TopicPartition(topic, partition) for partition in partitions.keys()]

            # Assign partitions
            consumer.assign(topic_partitions)

            # Get offsets for each partition FIRST (before seeking)
            # This forces librdkafka to initialize partition metadata
            import time
            logger.info(f"Fetching watermark offsets for {len(topic_partitions)} partitions...")

            offset_map = {}
            for tp in topic_partitions:
                try:
                    low, high = consumer.get_watermark_offsets(tp, timeout=10.0)
                    offset_map[tp.partition] = (low, high)
                    logger.debug(f"Partition {tp.partition}: low={low}, high={high}")
                except Exception as e:
                    logger.error(f"Failed to get watermark offsets for partition {tp.partition}: {e}")
                    raise

            # Now do multiple polls to ensure partitions are fully initialized
            logger.info("Initializing partition state with polling...")
            max_polls = 30
            poll_interval = 0.05

            for i in range(max_polls):
                msg = consumer.poll(timeout=poll_interval)
                if msg is None:
                    # No message available, continue polling
                    pass
                else:
                    # Message received - can be ignored, just using poll for initialization
                    if msg.error():
                        if msg.error().code() != KafkaError._PARTITION_EOF:
                            logger.debug(f"Poll error (poll {i+1}): {msg.error()}")
                    break

            # Verify assignment is still there
            if not consumer.assignment():
                raise KafkaException("Partition assignment lost during polling")

            # Now seek to desired position
            logger.info("Seeking to offset positions...")
            if from_beginning:
                # Seek to beginning of all partitions
                for tp in topic_partitions:
                    try:
                        consumer.seek(TopicPartition(tp.topic, tp.partition, 0))
                        logger.debug(f"Seeking partition {tp.partition} to offset 0")
                    except Exception as e:
                        logger.error(f"Failed to seek partition {tp.partition} to 0: {e}")
                        raise
            else:
                # Seek to end - N messages (to get last N messages)
                for tp in topic_partitions:
                    try:
                        low, high = offset_map[tp.partition]
                        # Calculate offset to start reading from (high - num_messages per partition)
                        start_offset = max(low, high - num_messages)
                        consumer.seek(TopicPartition(tp.topic, tp.partition, start_offset))
                        logger.debug(f"Seeking partition {tp.partition} to offset {start_offset} (high={high}, low={low})")
                    except Exception as e:
                        logger.error(f"Failed to seek partition {tp.partition}: {e}")
                        raise

            messages = []
            try:
                for _ in range(num_messages * len(topic_partitions)):  # Read from all partitions
                    msg = consumer.poll(timeout=2.0)

                    if msg is None:
                        logger.info("No more messages available")
                        break

                    if msg.error():
                        logger.error(f"Consumer error: {msg.error()}")
                        continue

                    # Deserialize message
                    try:
                        if value_deserializer:
                            value = value_deserializer(
                                msg.value(),
                                SerializationContext(topic, MessageField.VALUE)
                            )
                        else:
                            value = msg.value().decode("utf-8") if msg.value() else None

                        if key_deserializer and msg.key():
                            key = key_deserializer(
                                msg.key(),
                                SerializationContext(topic, MessageField.KEY)
                            )
                        else:
                            key = msg.key().decode("utf-8") if msg.key() else None

                        messages.append({
                            "topic": msg.topic(),
                            "partition": msg.partition(),
                            "offset": msg.offset(),
                            "timestamp": msg.timestamp()[1] if msg.timestamp()[0] > 0 else None,
                            "key": key,
                            "value": value,
                            "headers": dict(msg.headers()) if msg.headers() else {},
                        })

                    except Exception as e:
                        logger.error(f"Error deserializing message: {e}")
                        messages.append({
                            "topic": msg.topic(),
                            "partition": msg.partition(),
                            "offset": msg.offset(),
                            "error": str(e),
                            "raw_value": msg.value().hex() if msg.value() else None,
                        })

            finally:
                consumer.close()

            # Sort messages by timestamp and limit to requested number
            messages.sort(key=lambda m: m.get("timestamp", 0) or 0)
            messages = messages[:num_messages]

            logger.info(f"Consumed {len(messages)} messages from topic {topic}")
            return messages

        except Exception as e:
            logger.error(f"Error consuming messages: {e}")
            raise

    @staticmethod
    def _delivery_callback(err, msg):
        """Callback for message delivery reports."""
        if err:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(
                f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}"
            )
