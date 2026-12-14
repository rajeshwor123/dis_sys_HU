import asyncio
import sys
import tomllib
from pathlib import Path

from chat_service import ChatService
from communication.network import RaftNetwork
from communication.server import start_server
from interface.terminal_ui import TerminalUI
from raft.log_store import LogStore
from raft.node import RaftNode


def get_node_address(node_name) -> tuple[str, int]:
    """Fetch local node IP address from config.toml"""
    config_path = Path(__file__).resolve().with_name("config.toml")

    with config_path.open("rb") as config_file:
        config = tomllib.load(config_file)

    node_config = config["peers"][node_name.upper()]
    return node_config["host"].strip(), int(node_config["port"])


def get_peer_addresses(node_name) -> dict[str, str]:
    """Fetch peers IP addresses from config.toml"""
    config_path = Path(__file__).resolve().with_name("config.toml")

    with config_path.open("rb") as config_file:
        config = tomllib.load(config_file)

    local_node = node_name.upper()
    return {
        name: f"{peer['host'].strip()}:{int(peer['port'])}"
        for name, peer in config["peers"].items()
        if name.upper() != local_node
    }

async def main():
    """Start the local client and server, connect to peers, and run the user interface
    asyncio tasks manage the local server, peer-network connections, and UI updates
    """
    node_name = sys.argv[1].upper()
    local_ip, local_port = get_node_address(node_name)
    peers = get_peer_addresses(node_name)

    network = RaftNetwork(peers)
    data_directory = Path(__file__).resolve().parent / "data"
    data_directory.mkdir(exist_ok=True)
    log_store = LogStore(str(data_directory / f"{node_name}.db"))
    node = RaftNode(node_name, network, log_store=log_store)

    chat_service = ChatService(log_store, node, peers, network)
    chat_service.set_loop(asyncio.get_running_loop())
    terminal_ui = TerminalUI(chat_service)

    server_task = asyncio.create_task(
        start_server(node, local_port, local_ip)
    )
    connection_task = asyncio.create_task(network.connect())
    ui_task = asyncio.create_task(asyncio.to_thread(terminal_ui.run))

    try:
        watched_tasks = {server_task, connection_task, ui_task}
        while not ui_task.done():
            done, _ = await asyncio.wait(
                watched_tasks,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if server_task in done:
                server_task.result()
                watched_tasks.remove(server_task)

            if connection_task in done:
                connection_task.result()
                watched_tasks.remove(connection_task)

        await ui_task
    finally:
        for task in (server_task, connection_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(
            server_task,
            connection_task,
            return_exceptions=True,
        )
        await node.shutdown()
        await network.close()
        log_store.close()


if __name__ == "__main__":
    asyncio.run(main())
