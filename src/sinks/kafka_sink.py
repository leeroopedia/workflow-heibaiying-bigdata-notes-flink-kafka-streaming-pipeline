"""
Kafka sink connector for writing processed data back to Kafka topics.

Reference:
    Translated from KafkaStreamingJob.java in BigData-Notes, which uses
    FlinkKafkaProducer to write transformed results to an output topic.
"""

import logging
from typing import Any, Dict, Optional

from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import DataStream
from pyflink.datastream.connectors.kafka import FlinkKafkaProducer

logger = logging.getLogger(__name__)


def create_kafka_sink(
    stream: DataStream,
    topic: str,
    bootstrap_servers: str,
    extra_properties: Optional[Dict[str, str]] = None,
) -> None:
    """Add a Kafka sink to the DataStream, writing results to a Kafka topic.

    Args:
        stream: The DataStream whose elements will be sent to Kafka.
        topic: Target Kafka topic name.
        bootstrap_servers: Comma-separated list of Kafka broker addresses.
        extra_properties: Additional Kafka producer properties.

    Example:
        >>> create_kafka_sink(stream, "output-topic", "localhost:9092")
    """
    properties = {"bootstrap.servers": bootstrap_servers}
    if extra_properties:
        properties.update(extra_properties)

    logger.info("Creating Kafka sink: topic=%s, servers=%s", topic, bootstrap_servers)

    kafka_producer = FlinkKafkaProducer(
        topic=topic,
        serialization_schema=SimpleStringSchema(),
        producer_config=properties,
    )

    stream.add_sink(kafka_producer)
    logger.info("Kafka sink added to stream")
