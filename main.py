import argparse
import os
import asyncio

from config import NODES
from raft.node import RaftNode
from communication.server import start_server
from raft.replication import ReplicationManager
from communication.server import start_server
from communication.network import RaftNetwork
from raft.log_store import LogStore

async def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--id",
        required=True,
        choices=NODES.keys()
    )

    args = parser.parse_args()
    node_id = args.id

    peers = {
        node: address
        for node, address in NODES.items()
        if node != node_id
    }

    os.makedirs("data", exist_ok=True)
    database_path = f"data/{node_id}.db"

    log_store = LogStore(database_path)

    raft_node = RaftNode(node_id, list(peers.keys()), log_store)

    network = RaftNetwork(peers)

    raft_node.replication = ReplicationManager(
        raft_node.state,
        raft_node.log_store,
        network
    )

    print(f"Starting {node_id}")
    print(f"Database: {database_path}")
    print(f"Peers: {peers}")

    port = int(NODES[node_id].split(":")[-1])

    await start_server(raft_node, port)

if __name__ == "__main__":
    asyncio.run(main())