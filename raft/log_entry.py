from dataclasses import dataclass

@dataclass
class LogEntry:
    index: int
    term: int
    command_json: str