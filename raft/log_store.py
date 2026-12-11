import sqlite3
import threading
from raft.log_entry import LogEntry

"""
Used for creating persistant storage in sqlite3 for the node.
"""
class LogStore:
    def __init__(self, database_path):
        self.connection = sqlite3.connect(database_path, check_same_thread=False)
        self.lock = threading.RLock()

        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS log_entries (
                log_index INTEGER PRIMARY KEY,
                term INTEGER NOT NULL,
                command_json TEXT NOT NULL
            )
        """)
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS raft_metadata (
                singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                current_term INTEGER NOT NULL,
                voted_for TEXT
            )
        """)
        self.connection.execute("""
            INSERT OR IGNORE INTO raft_metadata
            (singleton, current_term, voted_for)
            VALUES (1, 0, NULL)
        """)

        self.connection.commit()

    def get_raft_state(self):
        with self.lock:
            row = self.connection.execute(
                """
                SELECT current_term, voted_for
                FROM raft_metadata
                WHERE singleton = 1
                """
            ).fetchone()

        return row[0], row[1]

    def save_raft_state(self, current_term, voted_for):
        with self.lock, self.connection:
            self.connection.execute(
                """
                INSERT OR REPLACE INTO raft_metadata
                (singleton, current_term, voted_for)
                VALUES (1, ?, ?)
                """,
                (current_term, voted_for),
            )

    def append(self, entry: LogEntry):
        with self.lock:
            with self.connection:
                self.connection.execute(
                    """
                    INSERT INTO log_entries
                    (log_index, term, command_json)
                    VALUES (?, ?, ?)
                    """,
                    (entry.index, entry.term, entry.command_json)
                )

    def get(self, index):
        with self.lock:
            cursor = self.connection.execute(
                """
                SELECT log_index, term, command_json
                FROM log_entries
                WHERE log_index = ?
                """,
                (index,)
            )

            row = cursor.fetchone()

        if row is None:
            return None

        return LogEntry(*row)

    def get_last_index(self):
        with self.lock:
            cursor = self.connection.execute(
                "SELECT MAX(log_index) FROM log_entries"
            )
            return cursor.fetchone()[0] or 0

    def get_last_term(self):
        index = self.get_last_index()

        if index == 0:
            return 0

        return self.get(index).term

    def get_from(self, index):
        with self.lock:
            cursor = self.connection.execute(
                """
                SELECT log_index, term, command_json
                FROM log_entries
                WHERE log_index >= ?
                ORDER BY log_index
                """,
                (index,)
            )

            return [LogEntry(*row) for row in cursor.fetchall()]

    def truncate_from(self, index):
        with self.lock:
            with self.connection:
                self.connection.execute(
                    "DELETE FROM log_entries WHERE log_index >= ?",
                    (index,)
                )

    def close(self):
        self.connection.close()