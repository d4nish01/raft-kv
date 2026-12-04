"""The replicated state machine: a plain key-value map."""
from __future__ import annotations


class KVStateMachine:
    def __init__(self) -> None:
        self._data: dict[str, str] = {}

    def apply(self, command: dict) -> str | None:
        op = command["op"]
        if op == "set":
            self._data[command["key"]] = command["value"]
            return command["value"]
        if op == "delete":
            return self._data.pop(command["key"], None)
        raise ValueError(f"unknown op: {op}")

    def get(self, key: str) -> str | None:
        return self._data.get(key)

    def keys(self) -> list[str]:
        return sorted(self._data)
