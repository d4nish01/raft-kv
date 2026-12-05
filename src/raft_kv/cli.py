"""Run a RaftKV node or a demo cluster.

Demo (in-process, three nodes):
    raftkv demo

Real node over TCP:
    raftkv node --id n1 --port 7001 --peers n2=localhost:7002,n3=localhost:7003
"""
from __future__ import annotations

import argparse
import random
import time

from .cluster import Cluster
from .node import Node, NotLeaderError
from .transport import Hub, InMemoryTransport, TcpTransport


def cmd_demo(args: argparse.Namespace) -> None:
    ids = ["n1", "n2", "n3"]
    hub = Hub()
    nodes = {i: Node(i, ids, InMemoryTransport(hub, i), rng=random.Random(i))
             for i in ids}
    cluster = Cluster(nodes, tick_seconds=0.05)
    cluster.start()
    try:
        leader = cluster.wait_for_leader()
        print(f"leader elected: {leader.id} (term {leader.current_term})")
        print("set x=1 ->", leader.submit({"op": "set", "key": "x", "value": "1"}))
        print("set y=2 ->", leader.submit({"op": "set", "key": "y", "value": "2"}))
        time.sleep(1.0)  # let replication settle
        for i in ids:
            n = nodes[i]
            print(f"  {i}: role={n.role.value} term={n.current_term} "
                  f"log={len(n.log)} commit={n.commit_index} "
                  f"x={n.get('x')} y={n.get('y')}")
    finally:
        cluster.stop()


def cmd_node(args: argparse.Namespace) -> None:
    peers = {}
    for spec in args.peers.split(","):
        node_id, addr = spec.split("=")
        host, port = addr.split(":")
        peers[node_id] = (host, int(port))
    transport = TcpTransport(args.host, args.port, peers)
    node = Node(args.id, list(peers) + [args.id], transport)
    print(f"node {args.id} listening on {args.host}:{args.port}, peers={list(peers)}")
    try:
        while True:
            node.tick()
            time.sleep(0.05)
    except KeyboardInterrupt:
        transport.stop()


def main() -> None:
    parser = argparse.ArgumentParser(prog="raftkv", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo", help="run a 3-node in-process demo").set_defaults(func=cmd_demo)
    p = sub.add_parser("node", help="run one node over TCP")
    p.add_argument("--id", required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--peers", required=True,
                   help="comma list of id=host:port for the OTHER nodes")
    p.set_defaults(func=cmd_node)
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
