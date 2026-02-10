"""
Kafka source connector for Flink streaming pipelines.

Sets up a FlinkKafkaConsumer to ingest data from Kafka topics into a Flink
DataStream. Supports configurable bootstrap servers, consumer groups, topics,
and deserialization schemas.

Reference:
    Original Java implementation in KafkaStreamingJob.java from BigData-Notes.
"""

import logging
from typing import Any, Dict, Optional

from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    FlinkKafkaConsumer,
)

logger = logging.getLogger(__name__)


def create_kafka_source(
    env: StreamExecutionEnvironment,
    topic: str,
    bootstrap_servers: str,
    group_id: str = "flink-consumer-group",
    extra_properties: Optional[Dict[str, str]] = None,
) -> Any:
    """Create a Kafka source and add it to the Flink streaming environment.

    Configures a FlinkKafkaConsumer with the specified Kafka connection
    properties and subscribes to the given topic. The returned DataStream
    contains string messages deserialized from Kafka.

    Args:
        env: The Flink StreamExecutionEnvironment.
        topic: Kafka topic name to consume from.
        bootstrap_servers: Comma-separated list of Kafka broker addresses
            (e.g., "localhost:9092").
        group_id: Consumer group ID for offset management.
        extra_properties: Additional Kafka consumer properties.

    Returns:
        A DataStream[str] of messages consumed from the Kafka topic.

    Example:
        >>> env = StreamExecutionEnvironment.get_execution_environment()
        >>> stream = create_kafka_source(
        ...     env, "my-topic", "localhost:9092"
        ... )
    """
    properties = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
    }
    if extra_properties:
        properties.update(extra_properties)

    logger.info(
        "Creating Kafka source: topic=%s, servers=%s, group=%s",
        topic,
        bootstrap_servers,
        group_id,
    )

    kafka_consumer = FlinkKafkaConsumer(
        topics=topic,
        deserialization_schema=SimpleStringSchema(),
        properties=properties,
    )

    stream = env.add_source(kafka_consumer)
    logger.info("Kafka source added to streaming environment")
    return stream
