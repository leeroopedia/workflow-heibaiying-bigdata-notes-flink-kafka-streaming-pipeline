"""
Print sink for debugging and development purposes.

Writes stream elements to stdout, useful for verifying pipeline behavior
during local development.
"""

import logging

from pyflink.datastream import DataStream

logger = logging.getLogger(__name__)


def create_print_sink(stream: DataStream) -> None:
    """Add a print sink to the DataStream for console output.

    Args:
        stream: The DataStream whose elements will be printed to stdout.

    Example:
        >>> create_print_sink(stream)
    """
    logger.info("Adding print sink to stream")
    stream.print()
