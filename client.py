
import asyncio
import os
import threading
import tomllib
from pathlib import Path

from chat_service import ChatService
from communication.network import RaftNetwork
from communication.server import start_server
from interface.terminal_ui import TerminalUI
from raft.log_store import LogStore
from raft.node import RaftNode
from raft.replication import ReplicationManager

def load_config(config_path=None):
    path = Path(config_path) if config_path else Path(__file__).resolve().parent / "config.toml"
    with path.open("rb") as config_file:
        return tomllib.load(config_file)


CONFIG = load_config()
LOCAL_NODE = CONFIG["node"]
NODE_ID = LOCAL_NODE["id"]


def build_peers():
    return {
        peer_id: f"{settings['host']}:{settings['port']}"
        for peer_id, settings in CONFIG["peers"].items()
        if peer_id != NODE_ID
    }


async def run_node(raft_node, chat_service):
    chat_service.set_loop(asyncio.get_running_loop())
    network = RaftNetwork(build_peers())
    raft_node.replication = ReplicationManager(
        raft_node.state,
        raft_node.log_store,
        network,
    )
    os.makedirs("data", exist_ok=True)

    print(f"Starting {NODE_ID}")
    print(f"Database: data/{NODE_ID}.db")
    print(f"Peers: {build_peers()}")

    port = int(LOCAL_NODE["port"])
    host = LOCAL_NODE["host"]
    await start_server(raft_node, port, host)


def main():
    peers = build_peers()
    os.makedirs("data", exist_ok=True)
    database_path = f"data/{NODE_ID}.db"
    log_store = LogStore(database_path)
    raft_node = RaftNode(NODE_ID, list(peers.keys()), log_store)

    chat_service = ChatService(log_store, raft_node, peers)

    node_thread = threading.Thread(
        target=lambda: asyncio.run(run_node(raft_node, chat_service)),
        name=f"raft-node-{NODE_ID}",
        daemon=True,
    )
    node_thread.start()

    terminal_ui = TerminalUI(chat_service)
    terminal_ui.run()

if __name__ == "__main__":
    main()
