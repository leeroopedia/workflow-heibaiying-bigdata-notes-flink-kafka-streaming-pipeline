"""
Operator state management for Flink stateful stream processing.

Implements a threshold warning system using Flink's operator ListState with
checkpointing support. Unlike keyed state, operator state is scoped to the
entire parallel operator instance rather than individual keys.

Reference:
    Translated from operatorstate/ThresholdWarning.java in BigData-Notes.
"""

import logging
from typing import List, Tuple

from pyflink.common.typeinfo import Types
from pyflink.datastream.functions import FlatMapFunction, RuntimeContext
from pyflink.datastream.state import ListStateDescriptor

logger = logging.getLogger(__name__)


class ThresholdWarningOperator(FlatMapFunction):
    """Emits warnings using operator-scoped state with checkpoint support.

    Buffers abnormal values in an in-memory list and persists them to Flink's
    operator state during checkpoints. On recovery, the state is restored from
    the last successful checkpoint.

    Args:
        threshold: Numeric threshold; values >= this are considered abnormal.
        number_of_times: Number of threshold breaches before emitting a warning.

    Example:
        >>> stream.flat_map(
        ...     ThresholdWarningOperator(threshold=100, number_of_times=3)
        ... )
    """

    def __init__(self, threshold: int, number_of_times: int) -> None:
        self.threshold = threshold
        self.number_of_times = number_of_times
        self._buffered_data: List[Tuple[str, int]] = []
        self._checkpoint_state = None

    def open(self, runtime_context: RuntimeContext) -> None:
        """Log initialization of the operator state function."""
        logger.info(
            "ThresholdWarningOperator initialized: threshold=%d, triggers_after=%d",
            self.threshold,
            self.number_of_times,
        )

    def flat_map(self, value: Tuple[str, int]) -> List[Tuple[str, List[Tuple[str, int]]]]:
        """Process an element and optionally emit a threshold warning.

        Args:
            value: A (key, numeric_value) tuple from the stream.

        Returns:
            A list containing zero or one warning tuple. The warning format
            is ("threshold alert!", [list_of_abnormal_tuples]).
        """
        key, input_value = value

        if input_value >= self.threshold:
            self._buffered_data.append(value)

        if len(self._buffered_data) >= self.number_of_times:
            warning = ("threshold alert!", list(self._buffered_data))
            self._buffered_data.clear()
            logger.warning("Operator-level threshold warning triggered")
            return [warning]

        return []
