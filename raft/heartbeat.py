import asyncio

from raft.state import NodeRole


class Heartbeat:
    def __init__(self, state, replication, interval=0.3):
        self.state = state
        self.replication = replication
        self.interval = interval
        self._task = None

    def start(self):
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())

    async def stop(self):
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _run(self):
        while self.state.role == NodeRole.LEADER:
            if self.replication is not None:
                await asyncio.gather(
                    *(
                        self.replication.replicate_to_peer(peer)
                        for peer in self.state.peers
                    )
                )
            await asyncio.sleep(self.interval)
