"""
JDBC sink connector for writing processed data to relational databases.

Implements a custom RichSinkFunction equivalent in PyFlink that writes
Employee records to a MySQL database via JDBC.

Reference:
    Translated from sink/FlinkToMySQLSink.java in BigData-Notes.
"""

import logging
from typing import Optional

from pyflink.datastream import DataStream, OutputTag
from pyflink.datastream.functions import SinkFunction

logger = logging.getLogger(__name__)


class JdbcSinkFunction(SinkFunction):
    """Writes stream elements to a relational database via JDBC.

    Opens a JDBC connection on initialization and executes INSERT statements
    for each incoming record. Connection is closed when the operator shuts down.

    Args:
        jdbc_url: JDBC connection URL (e.g.,
            "jdbc:mysql://localhost:3306/employees").
        username: Database username.
        password: Database password.
        table_name: Target table name.
        columns: Comma-separated column names for the INSERT statement.

    Example:
        >>> sink = JdbcSinkFunction(
        ...     jdbc_url="jdbc:mysql://localhost:3306/employees",
        ...     username="root",
        ...     password="password",
        ...     table_name="emp",
        ...     columns="name,age,birthday",
        ... )
    """

    def __init__(
        self,
        jdbc_url: str,
        username: str,
        password: str,
        table_name: str,
        columns: str,
    ) -> None:
        self.jdbc_url = jdbc_url
        self.username = username
        self.password = password
        self.table_name = table_name
        self.columns = columns
        self._connection = None
        self._cursor = None

    def invoke(self, value: dict, context: Optional[object] = None) -> None:
        """Insert a record into the target database table.

        Args:
            value: A dict with keys matching the configured column names.
            context: Flink sink invocation context (unused).
        """
        if self._connection is None:
            self._open_connection()

        cols = [c.strip() for c in self.columns.split(",")]
        placeholders = ", ".join(["%s"] * len(cols))
        sql = f"INSERT INTO {self.table_name} ({', '.join(cols)}) VALUES ({placeholders})"
        values = tuple(value.get(col) for col in cols)

        try:
            self._cursor.execute(sql, values)
            self._connection.commit()
        except Exception:
            logger.exception("Failed to insert record: %s", value)
            raise

    def _open_connection(self) -> None:
        """Open the JDBC/database connection."""
        try:
            import mysql.connector

            self._connection = mysql.connector.connect(
                host=self._parse_host(),
                port=self._parse_port(),
                database=self._parse_database(),
                user=self.username,
                password=self.password,
            )
            self._cursor = self._connection.cursor()
            logger.info("JDBC connection opened: %s", self.jdbc_url)
        except ImportError:
            logger.error(
                "mysql-connector-python is required for JDBC sink. "
                "Install it with: pip install mysql-connector-python"
            )
            raise

    def _parse_host(self) -> str:
        """Extract host from JDBC URL."""
        # jdbc:mysql://host:port/database
        url_part = self.jdbc_url.split("//")[1] if "//" in self.jdbc_url else self.jdbc_url
        return url_part.split(":")[0]

    def _parse_port(self) -> int:
        """Extract port from JDBC URL."""
        url_part = self.jdbc_url.split("//")[1] if "//" in self.jdbc_url else self.jdbc_url
        port_db = url_part.split(":")[1] if ":" in url_part else "3306"
        return int(port_db.split("/")[0])

    def _parse_database(self) -> str:
        """Extract database name from JDBC URL."""
        url_part = self.jdbc_url.split("//")[1] if "//" in self.jdbc_url else self.jdbc_url
        parts = url_part.split("/")
        if len(parts) > 1:
            db = parts[1].split("?")[0]
            return db
        return ""

    def close(self) -> None:
        """Close the database cursor and connection."""
        if self._cursor:
            self._cursor.close()
        if self._connection:
            self._connection.close()
        logger.info("JDBC connection closed")


def create_jdbc_sink(
    stream: DataStream,
    jdbc_url: str,
    username: str,
    password: str,
    table_name: str,
    columns: str,
) -> None:
    """Add a JDBC sink to the DataStream for writing to a relational database.

    Args:
        stream: The DataStream whose elements (dicts) will be inserted.
        jdbc_url: JDBC connection URL.
        username: Database username.
        password: Database password.
        table_name: Target table name.
        columns: Comma-separated column names.

    Example:
        >>> create_jdbc_sink(
        ...     stream,
        ...     jdbc_url="jdbc:mysql://localhost:3306/employees",
        ...     username="root",
        ...     password="password",
        ...     table_name="emp",
        ...     columns="name,age,birthday",
        ... )
    """
    logger.info("Creating JDBC sink: table=%s, url=%s", table_name, jdbc_url)
    sink = JdbcSinkFunction(
        jdbc_url=jdbc_url,
        username=username,
        password=password,
        table_name=table_name,
        columns=columns,
    )
    stream.add_sink(sink)
    logger.info("JDBC sink added to stream")
