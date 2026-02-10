# Flink Kafka Streaming Pipeline

> Build real-time streaming data pipelines with Apache Flink and Kafka, including transformations, stateful processing, and external sinks.

## Overview

### What is this?

A complete Apache Flink streaming pipeline that reads data from Kafka topics, applies transformations, manages state for complex event processing, and writes results to external systems like databases or other Kafka topics. It demonstrates the core patterns needed to build production-grade stream processing applications.

### Why use this?

Real-time data processing is essential for applications that need low-latency insights from continuous data streams. Without a structured pipeline like this, developers would need to manually wire Kafka consumers, implement fault-tolerant state management, handle checkpointing, and build custom connectors — all from scratch. This project provides a modular, reusable foundation for those tasks.

### When to use this?

Use this workflow when you need to:

- Process streaming data from Kafka with sub-second latency
- Apply stateful computations (e.g., threshold alerting, sessionization) over keyed event streams
- Write processed results to databases, file systems, or downstream Kafka topics
- Build fault-tolerant pipelines with Flink's checkpoint and state recovery mechanisms

**Example use cases:**

- Real-time sensor monitoring with threshold-based alerting
- Stream-to-database ETL for operational dashboards
- Kafka-to-Kafka message transformation and enrichment
- Continuous event aggregation with windowed computations

---

## Quick Start

### Prerequisites

- Python 3.8+
- Java 8 or 11 (required by PyFlink runtime)
- Apache Kafka cluster (or local instance for development)
- Optional: MySQL for the JDBC sink example

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-heibaiying-bigdata-notes-flink-kafka-streaming-pipeline.git
cd workflow-heibaiying-bigdata-notes-flink-kafka-streaming-pipeline
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run the Kafka-to-Kafka streaming pipeline (reads from one topic, writes to another)
python scripts/run_pipeline.py --config config/pipeline_config.yaml

# Print results to stdout instead of writing to Kafka
python scripts/run_pipeline.py --print-only

# Run the stateful threshold warning pipeline
python scripts/run_stateful_pipeline.py --threshold 100 --trigger-count 3

# Run the JDBC sink pipeline (writes employee records to MySQL)
python scripts/run_jdbc_sink_pipeline.py --config config/pipeline_config.yaml
```

---

## Project Structure

```
workflow-heibaiying-bigdata-notes-flink-kafka-streaming-pipeline/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml       # Pipeline configuration (Kafka, Flink, JDBC settings)
├── src/
│   ├── __init__.py
│   ├── source/
│   │   ├── __init__.py
│   │   └── kafka_source.py        # Kafka consumer source connector
│   ├── transforms/
│   │   ├── __init__.py
│   │   └── stream_transforms.py   # map, filter, flatMap, keyBy operators
│   ├── state/
│   │   ├── __init__.py
│   │   ├── keyed_state.py         # Keyed ListState threshold warning
│   │   └── operator_state.py      # Operator-level state with checkpointing
│   ├── sinks/
│   │   ├── __init__.py
│   │   ├── kafka_sink.py          # Kafka producer sink connector
│   │   ├── jdbc_sink.py           # MySQL/JDBC sink connector
│   │   └── print_sink.py          # Console output sink for debugging
│   └── models/
│       ├── __init__.py
│       └── employee.py            # Employee data model
├── scripts/
│   ├── run_pipeline.py            # Main Kafka-to-Kafka pipeline
│   ├── run_stateful_pipeline.py   # Stateful threshold alerting pipeline
│   └── run_jdbc_sink_pipeline.py  # Kafka-to-MySQL pipeline
└── tests/
    ├── __init__.py
    ├── test_models.py             # Employee model tests
    └── test_transforms.py         # Transformation logic tests
```

**Why this structure?** The pipeline is organized by processing stage — source, transforms, state, sinks — which mirrors the data flow through a streaming pipeline. This makes it straightforward to locate where data enters the system, how it is processed, and where it exits. Each stage is independently testable and replaceable.

---

## Configuration

All pipeline settings are managed through `config/pipeline_config.yaml`. Command-line arguments override config file values.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `kafka.source.bootstrap_servers` | Kafka broker addresses for consuming | `localhost:9092` |
| `kafka.source.topic` | Input Kafka topic | `flink-stream-in-topic` |
| `kafka.source.group_id` | Consumer group ID | `flink-consumer-group` |
| `kafka.sink.topic` | Output Kafka topic | `flink-stream-out-topic` |
| `flink.parallelism` | Flink job parallelism | `1` |
| `flink.checkpoint_interval_ms` | Checkpoint interval in milliseconds | `60000` |
| `jdbc.url` | MySQL JDBC connection URL | `jdbc:mysql://localhost:3306/employees` |
| `state.threshold` | Threshold value for alerting | `100` |
| `state.number_of_times` | Breach count before alert fires | `3` |

---

## Detailed Usage

### Step-by-Step Guide

The pipeline follows six steps that correspond to the Flink streaming programming model:

1. **Set up streaming environment** — Creates a `StreamExecutionEnvironment` with parallelism and checkpointing configured.

2. **Configure Kafka source** — Connects to Kafka using `FlinkKafkaConsumer` with the specified topic and consumer properties.

3. **Apply transformations** — Chains `map`, `filter`, `flatMap`, and `keyBy` operations to implement the processing logic.

4. **Manage state** — For stateful pipelines, uses keyed `ListState` or operator state to track values across events (e.g., threshold breach counting).

5. **Configure sink** — Writes output to a Kafka topic (`FlinkKafkaProducer`), a database (`JdbcSinkFunction`), or stdout (print sink).

6. **Execute pipeline** — Calls `env.execute()` to submit the job to the Flink runtime.

### Available Pipelines

| Script | Purpose | Input | Output |
|--------|---------|-------|--------|
| `run_pipeline.py` | Kafka-to-Kafka transform | String messages | Duplicated messages |
| `run_stateful_pipeline.py` | Threshold alerting | JSON sensor readings | Warning tuples |
| `run_jdbc_sink_pipeline.py` | Kafka-to-MySQL ETL | JSON employee records | MySQL table rows |

### Advanced Options

```bash
# Override Kafka settings via CLI
python scripts/run_pipeline.py \
    --bootstrap-servers kafka1:9092,kafka2:9092 \
    --source-topic my-input \
    --sink-topic my-output \
    --parallelism 4

# Use custom config file
python scripts/run_pipeline.py --config /path/to/custom_config.yaml
```

---

## Development

### Running Tests

```bash
# Run model and transform unit tests (no Flink cluster required)
python -m pytest tests/ -v

# Or with unittest directly
python -m unittest discover tests/
```

### Code Style

The project follows PEP 8 conventions. Type hints are used on all public function signatures.

---

## References

- [BigData-Notes by heibaiying](https://github.com/heibaiying/BigData-Notes) — Original Java implementation and tutorials
- [Apache Flink Documentation](https://nightlies.apache.org/flink/flink-docs-stable/) — Official Flink docs
- [PyFlink Documentation](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/python/overview/) — Python API for Flink
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/) — Kafka broker and client docs

---

## License

This project is for educational purposes. Based on [BigData-Notes](https://github.com/heibaiying/BigData-Notes) which is licensed under [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
