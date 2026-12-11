import asyncio
import grpc
import threading

from communication import raft_pb2, raft_pb2_grpc

"""
Creates grpc network that connects to other nodes and sends messages with grpc.
"""
class RaftNetwork:
    def __init__(self, peers):
        self.peers = peers
        self.channels = {}
        self.stubs = {}
        self.peer_status = {peer_id: False for peer_id in peers}
        self._status_lock = threading.Lock()
        self._connectivity_tasks = []

        for peer_id, address in peers.items():
            channel = grpc.aio.insecure_channel(address)
            self.channels[peer_id] = channel
            self.stubs[peer_id] = raft_pb2_grpc.RaftServiceStub(channel)

    async def _watch_peer(self, peer_id, channel):
        while True:
            state = channel.get_state(try_to_connect=True)
            with self._status_lock:
                self.peer_status[peer_id] = (
                    state == grpc.ChannelConnectivity.READY
                )
            await channel.wait_for_state_change(state)

    def is_peer_connected(self, peer_id):
        with self._status_lock:
            return self.peer_status[peer_id]

    async def connect(self):
        self._connectivity_tasks = [
            asyncio.create_task(self._watch_peer(peer_id, channel))
            for peer_id, channel in self.channels.items()
        ]
        await asyncio.gather(
            *(channel.channel_ready() for channel in self.channels.values())
        )

    async def send_append_entries(self, peer_id, request):
        return await self.stubs[peer_id].AppendEntries(request, timeout=0.5)

    async def send_request_vote(self, peer_id, request):
        return await self.stubs[peer_id].RequestVote(request)

    async def send_chat_message(self, peer_id, command_json):
        request = raft_pb2.ChatRequest(command_json=command_json)
        return await self.stubs[peer_id].SubmitChat(request, timeout=1.0)

    async def close(self):
        for task in self._connectivity_tasks:
            task.cancel()
        await asyncio.gather(
            *self._connectivity_tasks,
            return_exceptions=True,
        )
        await asyncio.gather(
            *(channel.close() for channel in self.channels.values())
        )