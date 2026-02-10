"""
Keyed state management for Flink stateful stream processing.

Implements a threshold warning system using Flink's keyed ListState. When
values for a key exceed a threshold a specified number of times, an alert is
emitted containing the offending values.

Reference:
    Translated from keyedstate/ThresholdWarning.java in BigData-Notes.
"""

import logging
from typing import List, Tuple

from pyflink.common.typeinfo import Types
from pyflink.datastream import RuntimeContext
from pyflink.datastream.functions import FlatMapFunction
from pyflink.datastream.state import ListStateDescriptor

logger = logging.getLogger(__name__)


class ThresholdWarningKeyed(FlatMapFunction):
    """Emits a warning when a key's values exceed a threshold too many times.

    Uses Flink keyed ListState to accumulate abnormal (above-threshold)
    values per key. When the accumulated count reaches ``number_of_times``,
    a warning tuple is emitted and the state is cleared.

    Args:
        threshold: Numeric threshold; values >= this are considered abnormal.
        number_of_times: Number of threshold breaches before emitting a warning.

    Example:
        >>> stream.key_by(lambda x: x[0]) \\
        ...       .flat_map(ThresholdWarningKeyed(threshold=100, number_of_times=3))
    """

    def __init__(self, threshold: int, number_of_times: int) -> None:
        self.threshold = threshold
        self.number_of_times = number_of_times
        self._abnormal_data = None

    def open(self, runtime_context: RuntimeContext) -> None:
        """Initialize keyed ListState from the runtime context."""
        descriptor = ListStateDescriptor(
            "abnormal_data",
            Types.LONG(),
        )
        self._abnormal_data = runtime_context.get_list_state(descriptor)
        logger.info(
            "ThresholdWarningKeyed initialized: threshold=%d, triggers_after=%d",
            self.threshold,
            self.number_of_times,
        )

    def flat_map(self, value: Tuple[str, int]) -> List[Tuple[str, List[int]]]:
        """Process an element and optionally emit a threshold warning.

        Args:
            value: A (key, numeric_value) tuple from the keyed stream.

        Returns:
            A list containing zero or one warning tuple. The warning format
            is (key + " exceeded threshold", [list_of_abnormal_values]).
        """
        key, input_value = value

        if input_value >= self.threshold:
            self._abnormal_data.add(input_value)

        abnormal_values = list(self._abnormal_data.get())

        if len(abnormal_values) >= self.number_of_times:
            warning = (f"{key} exceeded threshold", abnormal_values)
            self._abnormal_data.clear()
            logger.warning("Threshold warning for key=%s: %s", key, abnormal_values)
            return [warning]

        return []
