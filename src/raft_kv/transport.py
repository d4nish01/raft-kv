"""Transport abstraction.

The Raft node never touches sockets directly: it sends messages through a
Transport. Tests use InMemoryTransport to control delivery exactly (drops,
delays, partitions). The real deployment uses TcpTransport, which speaks
JSON lines over TCP.
"""
from __future__ import annotations

import json
import socket
import socketserver
import threading
from dataclasses import asdict
from typing import Any, Callable, Protocol

from .messages import (AppendEntries, AppendEntriesReply, LogEntry,
                       RequestVote, RequestVoteReply)

Handler = Callable[[str, dict], dict]


class Transport(Protocol):
    def send(self, target: str, rpc: str, payload: dict) -> dict: ...
    def serve(self, handler: Handler) -> None: ...
    def stop(self) -> None: ...


# ---- message <-> dict -------------------------------------------------

def encode(rpc: str, obj: Any) -> dict:
    return {"rpc": rpc, "body": asdict(obj)}


def decode(message: dict) -> tuple[str, Any]:
    rpc, body = message["rpc"], message["body"]
    if rpc == "RequestVote":
        return rpc, RequestVote(**body)
    if rpc == "AppendEntries":
        body["entries"] = [LogEntry(**e) for e in body["entries"]]
        return rpc, AppendEntries(**body)
    raise ValueError(f"unknown rpc: {rpc}")


# ---- in-memory transport (tests, demos) -------------------------------

class InMemoryTransport:
    """One hub delivers messages between named peers synchronously."""

    def __init__(self, hub: "Hub", address: str) -> None:
        self.hub = hub
        self.address = address

    def send(self, target: str, rpc: str, payload: dict) -> dict:
        return self.hub.deliver(self.address, target, rpc, payload)

    def serve(self, handler: Handler) -> None:
        self.hub.register(self.address, handler)

    def stop(self) -> None:
        self.hub.unregister(self.address)


class Hub:
    def __init__(self) -> None:
        self.handlers: dict[str, Handler] = {}
        self.partitions: set[frozenset[str]] = set()
        self.drop_all = False

    def register(self, address: str, handler: Handler) -> None:
        self.handlers[address] = handler

    def unregister(self, address: str) -> None:
        self.handlers.pop(address, None)

    def partition(self, a: str, b: str) -> None:
        self.partitions.add(frozenset({a, b}))

    def heal(self) -> None:
        self.partitions.clear()
        self.drop_all = False

    def deliver(self, src: str, dst: str, rpc: str, payload: dict) -> dict:
        if self.drop_all or frozenset({src, dst}) in self.partitions:
            raise TimeoutError(f"{src} -> {dst} partitioned")
        handler = self.handlers.get(dst)
        if handler is None:
            raise ConnectionError(f"{dst} is down")
        return handler(rpc, payload)


# ---- TCP transport (real deployment) -----------------------------------

class _TcpHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        for line in self.rfile:
            message = json.loads(line.decode())
            reply = self.server.raft_handler(message["rpc"], message["body"])  # type: ignore[attr-defined]
            self.wfile.write((json.dumps(reply) + "\n").encode())


class TcpTransport:
    def __init__(self, host: str, port: int, peers: dict[str, tuple[str, int]]) -> None:
        self.host, self.port = host, port
        self.peers = peers
        self._server: socketserver.ThreadingTCPServer | None = None
        self._thread: threading.Thread | None = None

    def send(self, target: str, rpc: str, payload: dict) -> dict:
        host, port = self.peers[target]
        with socket.create_connection((host, port), timeout=2.0) as sock:
            sock.sendall((json.dumps({"rpc": rpc, "body": payload}) + "\n").encode())
            f = sock.makefile("r")
            return json.loads(f.readline().decode())

    def serve(self, handler: Handler) -> None:
        server = socketserver.ThreadingTCPServer((self.host, self.port), _TcpHandler)
        server.raft_handler = handler  # type: ignore[attr-defined]
        self._server = server
        self._thread = threading.Thread(target=server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()
            self._server.server_close()
