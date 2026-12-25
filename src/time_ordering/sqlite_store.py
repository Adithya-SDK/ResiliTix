
"""SQLite-backed storage for durable logical clock state."""

import sqlite3
from contextlib import closing
from pathlib import Path


class SQLiteClockStore:
    """Store a node's logical clock in a SQLite database."""

    MAX_TIME = 2**63 - 1

    def __init__(
        self,
        db_path: str | Path,
        *,
        initialize: bool = False,
    ) -> None:
        self.db_path = Path(db_path).resolve()

        if initialize:
            self._initialize()

        self.load()

    def _connect(self) -> sqlite3.Connection:
        """Open an existing database without creating a new one."""
        uri = self.db_path.as_uri() + "?mode=rw"
        return sqlite3.connect(uri, uri=True, timeout=5.0)

    def _initialize(self) -> None:
        """Explicitly initialize clock storage for a new node."""
        with closing(sqlite3.connect(self.db_path)) as conn:
            with conn:
                conn.execute("PRAGMA synchronous = FULL")
                conn.execute("BEGIN IMMEDIATE")

                conn.execute("""
                    CREATE TABLE logical_clock (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        logical_time INTEGER NOT NULL
                            CHECK (logical_time >= 0)
                    )
                """)

                conn.execute("""
                    INSERT INTO logical_clock
                        (id, logical_time)
                    VALUES (1, 0)
                """)

    @classmethod
    def _validate_time(cls, value: int) -> None:
        """Validate the supported SQLite integer range."""
        if type(value) is not int:
            raise TypeError("Logical time must be an integer")

        if not 0 <= value <= cls.MAX_TIME:
            raise ValueError("Logical time outside SQLite range")

    def load(self) -> int:
        """Recover the last durably saved logical time."""
        with closing(self._connect()) as conn:
            row = conn.execute("""
                SELECT logical_time
                FROM logical_clock
                WHERE id = 1
            """).fetchone()

        if row is None:
            raise RuntimeError("Missing logical clock state")

        self._validate_time(row[0])
        return row[0]

    def save(self, logical_time: int) -> None:
        """Durably save a strictly increasing logical timestamp."""
        self._validate_time(logical_time)

        with closing(self._connect()) as conn:
            with conn:
                conn.execute("PRAGMA synchronous = FULL")
                conn.execute("BEGIN IMMEDIATE")

                updated = conn.execute("""
                    UPDATE logical_clock
                    SET logical_time = ?
                    WHERE id = 1
                      AND logical_time < ?
                """, (logical_time, logical_time))

                if updated.rowcount != 1:
                    raise ValueError(
                        "Logical time must increase "
                        "and stored state must exist"
                    )
