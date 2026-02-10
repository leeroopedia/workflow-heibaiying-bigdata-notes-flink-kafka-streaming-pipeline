#!/usr/bin/env python3
"""
Pipeline demonstrating custom JDBC sink for writing to MySQL.

Reads employee data from Kafka (JSON format), parses it, and writes
records to a MySQL table using a custom sink function.

Usage:
    python scripts/run_jdbc_sink_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_jdbc_sink_pipeline.py --help
"""

import argparse
import json
import logging
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyflink.datastream import StreamExecutionEnvironment

from src.source.kafka_source import create_kafka_source
from src.transforms.stream_transforms import apply_filter_transform, apply_map_transform
from src.sinks.jdbc_sink import create_jdbc_sink

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(config_path: str) -> dict:
    """Load pipeline configuration from a YAML file."""
    path = Path(config_path)
    if not path.exists():
        return {}
    with open(path) as f:
        return yaml.safe_load(f) or {}


def parse_employee(message: str) -> dict:
    """Parse a JSON employee record from Kafka.

    Expected format: {"name": "Alice", "age": 30, "birthday": "1994-05-15"}

    Args:
        message: Raw JSON string.

    Returns:
        Dict with employee fields, or None if parsing fails.
    """
    try:
        return json.loads(message)
    except (json.JSONDecodeError, ValueError):
        logger.warning("Failed to parse employee record: %s", message)
        return None


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        default="config/pipeline_config.yaml",
        help="Path to YAML configuration file",
    )
    parser.add_argument("--source-topic", help="Override Kafka source topic")
    parser.add_argument("--bootstrap-servers", help="Override Kafka bootstrap servers")
    parser.add_argument("--jdbc-url", help="Override JDBC connection URL")
    args = parser.parse_args()

    config = load_config(args.config)
    kafka_cfg = config.get("kafka", {})
    flink_cfg = config.get("flink", {})
    jdbc_cfg = config.get("jdbc", {})

    bootstrap_servers = (
        args.bootstrap_servers
        or kafka_cfg.get("source", {}).get("bootstrap_servers", "localhost:9092")
    )
    source_topic = (
        args.source_topic
        or kafka_cfg.get("source", {}).get("topic", "flink-stream-in-topic")
    )
    jdbc_url = args.jdbc_url or jdbc_cfg.get("url", "jdbc:mysql://localhost:3306/employees")
    jdbc_user = jdbc_cfg.get("username", "root")
    jdbc_pass = jdbc_cfg.get("password", "password")
    table_name = jdbc_cfg.get("table_name", "emp")
    columns = jdbc_cfg.get("columns", "name,age,birthday")
    job_name = "Flink JDBC Sink Pipeline"

    logger.info("Starting %s", job_name)

    # Step 1: Set up environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(flink_cfg.get("parallelism", 1))

    # Step 2: Configure Kafka source
    stream = create_kafka_source(
        env=env,
        topic=source_topic,
        bootstrap_servers=bootstrap_servers,
    )

    # Step 3: Parse and validate employee records
    parsed = apply_map_transform(stream, parse_employee, name="parse-employee")
    valid = apply_filter_transform(parsed, lambda x: x is not None, name="filter-invalid")

    # Step 5: Write to MySQL via JDBC sink
    create_jdbc_sink(
        stream=valid,
        jdbc_url=jdbc_url,
        username=jdbc_user,
        password=jdbc_pass,
        table_name=table_name,
        columns=columns,
    )

    # Step 6: Execute
    logger.info("Submitting Flink job: %s", job_name)
    env.execute(job_name)


if __name__ == "__main__":
    main()
