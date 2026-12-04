"""RPC message types exchanged between Raft nodes."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class LogEntry:
    term: int
    command: dict  # e.g. {"op": "set", "key": "x", "value": "1"} or {"op": "delete", "key": "x"}


@dataclass
class RequestVote:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass
class RequestVoteReply:
    term: int
    vote_granted: bool


@dataclass
class AppendEntries:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: list[LogEntry] = field(default_factory=list)
    leader_commit: int = 0


@dataclass
class AppendEntriesReply:
    term: int
    success: bool
    match_index: int = 0  # highest index the follower is known to hold
