"""Sink connectors for the Flink streaming pipeline."""

from src.sinks.jdbc_sink import create_jdbc_sink
from src.sinks.kafka_sink import create_kafka_sink
from src.sinks.print_sink import create_print_sink

__all__ = ["create_jdbc_sink", "create_kafka_sink", "create_print_sink"]
