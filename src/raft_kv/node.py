"""The Raft node: leader election, log replication, commit, apply.

Follows the Raft paper (Ongaro & Ousterhout, 2014) figure 2 state rules.
Single-threaded core driven by tick(): the caller (or a background thread)
advances time, which makes elections deterministic and testable.
"""
from __future__ import annotations

import enum
import random
import threading

from .messages import (AppendEntries, AppendEntriesReply, LogEntry,
                       RequestVote, RequestVoteReply)
from .statemachine import KVStateMachine
from .transport import Transport, decode, encode


class Role(enum.Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class Node:
    HEARTBEAT_INTERVAL = 5        # ticks between leader heartbeats
    ELECTION_TIMEOUT_MIN = 15     # ticks before a follower starts an election
    ELECTION_TIMEOUT_MAX = 30

    def __init__(self, node_id: str, peers: list[str], transport: Transport,
                 rng: random.Random | None = None) -> None:
        self.id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.transport = transport
        self.rng = rng or random.Random()

        # persistent state
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[LogEntry] = []  # index 0 is entry 1

        # volatile state
        self.commit_index = 0
        self.last_applied = 0
        self.role = Role.FOLLOWER
        self.leader_id: str | None = None
        self.votes_received: set[str] = set()
        self.kv = KVStateMachine()

        # leader state
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}

        self._ticks_since_heartbeat = 0
        self._ticks_since_sent = 0
        self._election_timeout = self._new_election_timeout()
        self._pending: dict[int, threading.Event] = {}  # log index -> committed event
        self._client_results: dict[int, str | None] = {}
        self._lock = threading.RLock()

        transport.serve(self._handle)

    # -- helpers ---------------------------------------------------------

    def _new_election_timeout(self) -> int:
        return self.rng.randint(self.ELECTION_TIMEOUT_MIN, self.ELECTION_TIMEOUT_MAX)

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def _entry(self, index: int) -> LogEntry:
        """1-based log access."""
        return self.log[index - 1]

    def _majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def _become_follower(self, term: int, leader: str | None = None) -> None:
        self.current_term = term
        self.role = Role.FOLLOWER
        self.voted_for = None
        self.leader_id = leader
        self._ticks_since_heartbeat = 0
        self._election_timeout = self._new_election_timeout()

    def _become_leader(self) -> None:
        self.role = Role.LEADER
        self.leader_id = self.id
        last = self.last_log_index + 1
        self.next_index = {p: last for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self._send_heartbeats()

    # -- time ------------------------------------------------------------

    def tick(self) -> None:
        """Advance the node clock by one tick."""
        with self._lock:
            if self.role == Role.LEADER:
                self._ticks_since_sent += 1
                if self._ticks_since_sent >= self.HEARTBEAT_INTERVAL:
                    self._ticks_since_sent = 0
                    self._send_heartbeats()
            else:
                self._ticks_since_heartbeat += 1
                if self._ticks_since_heartbeat >= self._election_timeout:
                    self._start_election()
            self._apply_committed()

    # -- elections --------------------------------------------------------

    def _start_election(self) -> None:
        self.role = Role.CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes_received = {self.id}
        self._ticks_since_heartbeat = 0
        self._election_timeout = self._new_election_timeout()
        request = RequestVote(term=self.current_term, candidate_id=self.id,
                              last_log_index=self.last_log_index,
                              last_log_term=self.last_log_term)
        for peer in self.peers:
            try:
                reply = self.transport.send(peer, "RequestVote",
                                            encode("RequestVote", request)["body"])
            except (TimeoutError, ConnectionError):
                continue
            rvr = RequestVoteReply(**reply)
            if rvr.term > self.current_term:
                self._become_follower(rvr.term)
                return
            if self.role == Role.CANDIDATE and rvr.vote_granted:
                self.votes_received.add(peer)
        if self.role == Role.CANDIDATE and len(self.votes_received) >= self._majority():
            self._become_leader()

    def _on_request_vote(self, rv: RequestVote) -> dict:
        if rv.term > self.current_term:
            self._become_follower(rv.term)
        grant = False
        if (rv.term == self.current_term
                and (self.voted_for in (None, rv.candidate_id))
                and (rv.last_log_term, rv.last_log_index)
                >= (self.last_log_term, self.last_log_index)):
            grant = True
            self.voted_for = rv.candidate_id
            self._ticks_since_heartbeat = 0
        return encode_reply(RequestVoteReply(term=self.current_term, vote_granted=grant))

    # -- replication -------------------------------------------------------

    def _send_heartbeats(self) -> None:
        for peer in self.peers:
            self._replicate_to(peer)

    def _replicate_to(self, peer: str) -> None:
        next_idx = self.next_index.get(peer, self.last_log_index + 1)
        prev_log_index = next_idx - 1
        prev_log_term = self._entry(prev_log_index).term if prev_log_index > 0 else 0
        entries = self.log[prev_log_index:]
        ae = AppendEntries(term=self.current_term, leader_id=self.id,
                           prev_log_index=prev_log_index,
                           prev_log_term=prev_log_term,
                           entries=list(entries),
                           leader_commit=self.commit_index)
        try:
            reply = self.transport.send(peer, "AppendEntries",
                                        encode("AppendEntries", ae)["body"])
        except (TimeoutError, ConnectionError):
            return
        aer = AppendEntriesReply(**reply)
        if aer.term > self.current_term:
            self._become_follower(aer.term)
            return
        if self.role != Role.LEADER:
            return
        if aer.success:
            self.match_index[peer] = aer.match_index
            self.next_index[peer] = aer.match_index + 1
            self._advance_commit_index()
        else:
            self.next_index[peer] = max(1, next_idx - 1)

    def _advance_commit_index(self) -> None:
        for n in range(self.last_log_index, self.commit_index, -1):
            if self._entry(n).term != self.current_term:
                continue  # only current-term entries count for majority commit
            replicated = 1 + sum(1 for p in self.peers if self.match_index.get(p, 0) >= n)
            if replicated >= self._majority():
                self.commit_index = n
                break
        self._apply_committed()

    def _on_append_entries(self, ae: AppendEntries) -> dict:
        if ae.term < self.current_term:
            return encode_reply(AppendEntriesReply(term=self.current_term,
                                                   success=False,
                                                   match_index=self.last_log_index))
        self._ticks_since_heartbeat = 0
        self._election_timeout = self._new_election_timeout()
        if ae.term > self.current_term or self.role != Role.FOLLOWER:
            self._become_follower(ae.term)
        self.leader_id = ae.leader_id

        # consistency check
        if ae.prev_log_index > 0:
            if ae.prev_log_index > self.last_log_index:
                return encode_reply(AppendEntriesReply(term=self.current_term,
                                                       success=False,
                                                       match_index=self.last_log_index))
            if self._entry(ae.prev_log_index).term != ae.prev_log_term:
                # delete the conflicting entry and everything after it
                del self.log[ae.prev_log_index - 1:]
                return encode_reply(AppendEntriesReply(term=self.current_term,
                                                       success=False,
                                                       match_index=self.last_log_index))

        # append new entries, replacing conflicts
        for i, entry in enumerate(ae.entries):
            idx = ae.prev_log_index + 1 + i
            if idx <= self.last_log_index:
                if self._entry(idx).term != entry.term:
                    del self.log[idx - 1:]
                    self.log.append(entry)
            else:
                self.log.append(entry)

        if ae.leader_commit > self.commit_index:
            self.commit_index = min(ae.leader_commit, self.last_log_index)
        self._apply_committed()
        return encode_reply(AppendEntriesReply(term=self.current_term,
                                               success=True,
                                               match_index=self.last_log_index))

    # -- applying ----------------------------------------------------------

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self._entry(self.last_applied)
            self._client_results[self.last_applied] = self.kv.apply(entry.command)
            event = self._pending.pop(self.last_applied, None)
            if event:
                event.set()

    # -- client API --------------------------------------------------------

    def submit(self, command: dict, timeout_ticks: int = 200) -> str | None:
        """Propose a command; returns the applied result once committed."""
        with self._lock:
            if self.role != Role.LEADER:
                raise NotLeaderError(self.leader_id)
            self.log.append(LogEntry(term=self.current_term, command=command))
            index = self.last_log_index
            event = threading.Event()
            self._pending[index] = event
            self._send_heartbeats()
        for _ in range(timeout_ticks):
            if event.wait(timeout=0.01):
                return self._client_results.get(index)
        raise TimeoutError(f"command at index {index} was not committed")

    def get(self, key: str) -> str | None:
        with self._lock:
            return self.kv.get(key)

    # -- RPC plumbing ------------------------------------------------------

    def _handle(self, rpc: str, body: dict) -> dict:
        with self._lock:
            _, message = decode({"rpc": rpc, "body": body})
            if rpc == "RequestVote":
                return self._on_request_vote(message)
            if rpc == "AppendEntries":
                return self._on_append_entries(message)
            raise ValueError(rpc)


class NotLeaderError(Exception):
    def __init__(self, leader: str | None) -> None:
        self.leader = leader
        super().__init__(f"not the leader; leader is {leader}")


def encode_reply(obj) -> dict:
    from dataclasses import asdict
    return asdict(obj)
