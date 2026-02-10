#!/usr/bin/env python3
"""
Main entry point for the Flink Kafka Streaming Pipeline.

Reads messages from a Kafka topic, applies transformations (map, filter),
and writes results to an output Kafka topic or prints to stdout.

Usage:
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --help
    python scripts/run_pipeline.py --source-topic my-input --sink-topic my-output
"""

import argparse
import logging
import sys
from pathlib import Path

import yaml

# Add project root to path so imports work when running from scripts/
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyflink.datastream import StreamExecutionEnvironment

from src.source.kafka_source import create_kafka_source
from src.transforms.stream_transforms import apply_filter_transform, apply_map_transform
from src.sinks.kafka_sink import create_kafka_sink
from src.sinks.print_sink import create_print_sink

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(config_path: str) -> dict:
    """Load pipeline configuration from a YAML file.

    Args:
        config_path: Path to the YAML configuration file.

    Returns:
        Configuration dictionary.
    """
    path = Path(config_path)
    if not path.exists():
        logger.warning("Config file not found: %s. Using defaults.", config_path)
        return {}
    with open(path) as f:
        return yaml.safe_load(f) or {}


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        default="config/pipeline_config.yaml",
        help="Path to YAML configuration file (default: config/pipeline_config.yaml)",
    )
    parser.add_argument(
        "--source-topic",
        help="Override Kafka source topic from config",
    )
    parser.add_argument(
        "--sink-topic",
        help="Override Kafka sink topic from config",
    )
    parser.add_argument(
        "--bootstrap-servers",
        help="Override Kafka bootstrap servers from config",
    )
    parser.add_argument(
        "--print-only",
        action="store_true",
        help="Print results to stdout instead of writing to Kafka",
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        help="Override Flink parallelism from config",
    )
    args = parser.parse_args()

    config = load_config(args.config)
    kafka_cfg = config.get("kafka", {})
    flink_cfg = config.get("flink", {})

    bootstrap_servers = (
        args.bootstrap_servers
        or kafka_cfg.get("source", {}).get("bootstrap_servers", "localhost:9092")
    )
    source_topic = (
        args.source_topic
        or kafka_cfg.get("source", {}).get("topic", "flink-stream-in-topic")
    )
    sink_topic = (
        args.sink_topic
        or kafka_cfg.get("sink", {}).get("topic", "flink-stream-out-topic")
    )
    group_id = kafka_cfg.get("source", {}).get("group_id", "flink-consumer-group")
    parallelism = args.parallelism or flink_cfg.get("parallelism", 1)
    job_name = flink_cfg.get("job_name", "Flink Kafka Streaming Pipeline")
    checkpoint_interval = flink_cfg.get("checkpoint_interval_ms", 60000)

    logger.info("Starting %s", job_name)
    logger.info(
        "Config: source=%s, sink=%s, servers=%s, parallelism=%d",
        source_topic,
        sink_topic,
        bootstrap_servers,
        parallelism,
    )

    # Step 1: Set up Flink streaming environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(parallelism)
    env.enable_checkpointing(checkpoint_interval)

    # Step 2: Configure Kafka source
    stream = create_kafka_source(
        env=env,
        topic=source_topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
    )

    # Step 3: Apply transformations
    # Example: filter out empty messages and duplicate the content (mirrors Java example)
    filtered = apply_filter_transform(
        stream,
        lambda msg: msg is not None and len(msg.strip()) > 0,
        name="filter-empty",
    )
    transformed = apply_map_transform(
        filtered,
        lambda msg: msg + msg,
        name="duplicate-content",
    )

    # Step 5: Configure sink
    if args.print_only:
        create_print_sink(transformed)
    else:
        create_kafka_sink(
            stream=transformed,
            topic=sink_topic,
            bootstrap_servers=bootstrap_servers,
        )

    # Step 6: Execute the pipeline
    logger.info("Submitting Flink job: %s", job_name)
    env.execute(job_name)
    logger.info("Pipeline completed successfully")


if __name__ == "__main__":
    main()
