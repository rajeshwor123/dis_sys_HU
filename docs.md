# How to test (for Now)
create 3 test files: test_node2.py and test_node3.py are same as test_node1.py just change the ip and node id in main function and then run each of them in three separate terminal. 

## test_node1.py:
```python
import asyncio
from communication.network import RaftNetwork
from communication.server import start_server
from raft.node import RaftNode


peers = {
    "node1": "127.0.0.1:9001",
    "node2": "127.0.0.1:9002",
    "node3": "127.0.0.1:9003",
}


async def main():
    network = RaftNetwork(peers)
    node = RaftNode("node1", network)

    await start_server(node, 9001)


if __name__ == "__main__":
    asyncio.run(main())
```