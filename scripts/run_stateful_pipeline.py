#!/usr/bin/env python3
"""
Stateful streaming pipeline demonstrating Flink state management.

Reads numeric sensor data from Kafka, applies threshold-based alerting
using keyed state, and outputs warnings to stdout or a Kafka topic.

Usage:
    python scripts/run_stateful_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_stateful_pipeline.py --threshold 100 --trigger-count 3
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
from src.transforms.stream_transforms import apply_keyby_transform, apply_map_transform
from src.state.keyed_state import ThresholdWarningKeyed
from src.sinks.print_sink import create_print_sink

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


def parse_sensor_reading(message: str):
    """Parse a JSON sensor reading into a (sensor_id, value) tuple.

    Expected JSON format: {"sensor_id": "sensor-1", "value": 150}

    Args:
        message: Raw JSON string from Kafka.

    Returns:
        A (sensor_id, value) tuple, or None if parsing fails.
    """
    try:
        data = json.loads(message)
        return (data["sensor_id"], int(data["value"]))
    except (json.JSONDecodeError, KeyError, ValueError):
        logger.warning("Failed to parse sensor reading: %s", message)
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
    parser.add_argument("--threshold", type=int, help="Alert threshold value")
    parser.add_argument("--trigger-count", type=int, help="Number of breaches before alert")
    parser.add_argument("--source-topic", help="Override Kafka source topic")
    parser.add_argument("--bootstrap-servers", help="Override Kafka bootstrap servers")
    args = parser.parse_args()

    config = load_config(args.config)
    kafka_cfg = config.get("kafka", {})
    flink_cfg = config.get("flink", {})
    state_cfg = config.get("state", {})

    bootstrap_servers = (
        args.bootstrap_servers
        or kafka_cfg.get("source", {}).get("bootstrap_servers", "localhost:9092")
    )
    source_topic = (
        args.source_topic
        or kafka_cfg.get("source", {}).get("topic", "flink-stream-in-topic")
    )
    threshold = args.threshold or state_cfg.get("threshold", 100)
    trigger_count = args.trigger_count or state_cfg.get("number_of_times", 3)
    job_name = "Stateful Threshold Warning Pipeline"

    logger.info("Starting %s", job_name)
    logger.info("Threshold=%d, trigger_count=%d", threshold, trigger_count)

    # Step 1: Set up environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(flink_cfg.get("parallelism", 1))
    env.enable_checkpointing(flink_cfg.get("checkpoint_interval_ms", 60000))

    # Step 2: Configure Kafka source
    stream = create_kafka_source(
        env=env,
        topic=source_topic,
        bootstrap_servers=bootstrap_servers,
    )

    # Step 3: Parse sensor readings
    parsed = apply_map_transform(
        stream,
        parse_sensor_reading,
        name="parse-sensor",
    )

    # Filter out failed parses
    valid = parsed.filter(lambda x: x is not None).name("filter-invalid")

    # Step 4: Key by sensor_id and apply stateful threshold warning
    keyed = apply_keyby_transform(valid, lambda x: x[0])
    warnings = keyed.flat_map(
        ThresholdWarningKeyed(threshold=threshold, number_of_times=trigger_count)
    )

    # Step 5: Print warnings
    create_print_sink(warnings)

    # Step 6: Execute
    logger.info("Submitting Flink job: %s", job_name)
    env.execute(job_name)


if __name__ == "__main__":
    main()
