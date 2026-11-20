from dataclasses import dataclass
from typing import Any

@dataclass
class LogEntry:
    index: int
    term: int
    command_json: str