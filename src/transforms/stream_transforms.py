"""
Data transformation operators for Flink DataStreams.

Provides composable transformation functions (map, flatMap, filter, keyBy)
that can be chained to build the processing logic of the streaming pipeline.

Reference:
    Original Java examples from Flink_Data_Transformation.md and
    KafkaStreamingJob.java from BigData-Notes.
"""

import logging
from typing import Any, Callable, Optional

from pyflink.datastream import DataStream, KeyedStream

logger = logging.getLogger(__name__)


def apply_map_transform(
    stream: DataStream,
    map_func: Callable[[Any], Any],
    name: Optional[str] = None,
) -> DataStream:
    """Apply a one-to-one map transformation on the DataStream.

    Each input element is transformed into exactly one output element.

    Args:
        stream: Input DataStream.
        map_func: Function that takes one element and returns one element.
        name: Optional operator name for the Flink web UI.

    Returns:
        Transformed DataStream.

    Example:
        >>> result = apply_map_transform(stream, lambda x: x.upper())
    """
    logger.debug("Applying map transform: %s", name or "unnamed")
    result = stream.map(map_func)
    if name:
        result = result.name(name)
    return result


def apply_filter_transform(
    stream: DataStream,
    filter_func: Callable[[Any], bool],
    name: Optional[str] = None,
) -> DataStream:
    """Apply a filter transformation, keeping only elements that satisfy the predicate.

    Args:
        stream: Input DataStream.
        filter_func: Predicate function returning True for elements to keep.
        name: Optional operator name for the Flink web UI.

    Returns:
        Filtered DataStream.

    Example:
        >>> result = apply_filter_transform(stream, lambda x: len(x) > 5)
    """
    logger.debug("Applying filter transform: %s", name or "unnamed")
    result = stream.filter(filter_func)
    if name:
        result = result.name(name)
    return result


def apply_flatmap_transform(
    stream: DataStream,
    flatmap_func: Callable[[Any, Any], None],
    name: Optional[str] = None,
) -> DataStream:
    """Apply a flat-map transformation, producing zero or more output elements per input.

    Args:
        stream: Input DataStream.
        flatmap_func: Function that takes (value, collector) and emits zero
            or more elements via collector.collect().
        name: Optional operator name for the Flink web UI.

    Returns:
        Flat-mapped DataStream.

    Example:
        >>> def split_words(value, collector):
        ...     for word in value.split():
        ...         collector.collect(word)
        >>> result = apply_flatmap_transform(stream, split_words)
    """
    logger.debug("Applying flat-map transform: %s", name or "unnamed")
    result = stream.flat_map(flatmap_func)
    if name:
        result = result.name(name)
    return result


def apply_keyby_transform(
    stream: DataStream,
    key_selector: Callable[[Any], Any],
) -> KeyedStream:
    """Partition the stream by a key for downstream stateful operations.

    Args:
        stream: Input DataStream.
        key_selector: Function that extracts the key from each element.

    Returns:
        A KeyedStream partitioned by the extracted key.

    Example:
        >>> keyed = apply_keyby_transform(stream, lambda x: x[0])
    """
    logger.debug("Applying key-by transform")
    return stream.key_by(key_selector)
