"""Run a multi-node RaftKV cluster (background clock thread per node)."""
from __future__ import annotations

import threading
import time

from .node import Node


class Cluster:
    def __init__(self, nodes: dict[str, Node], tick_seconds: float = 0.05) -> None:
        self.nodes = nodes
        self.tick_seconds = tick_seconds
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

    def start(self) -> None:
        for node in self.nodes.values():
            t = threading.Thread(target=self._run, args=(node,), daemon=True)
            t.start()
            self._threads.append(t)

    def _run(self, node: Node) -> None:
        while not self._stop.is_set():
            node.tick()
            time.sleep(self.tick_seconds)

    def stop(self) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=2)

    def leader(self) -> Node | None:
        from .node import Role
        leaders = [n for n in self.nodes.values() if n.role == Role.LEADER]
        return leaders[0] if leaders else None

    def wait_for_leader(self, timeout: float = 15.0) -> Node:
        deadline = time.time() + timeout
        while time.time() < deadline:
            leader = self.leader()
            if leader is not None:
                return leader
            time.sleep(0.05)
        raise TimeoutError("no leader elected")
