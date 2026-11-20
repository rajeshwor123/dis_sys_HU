import asyncio
import grpc

from communication import raft_pb2_grpc

class RaftNetwork:
    def __init__(self, peers):
        self.peers = peers
        self.channels = {}
        self.stubs = {}

        for peer_id, address in peers.items():
            channel = grpc.aio.insecure_channel(address)

            self.channels[peer_id] = channel
            self.stubs[peer_id] = raft_pb2_grpc.RaftServiceStub(channel)

    async def send_append_entries(self, peer_id, request):
        stub = self.stubs[peer_id]
        return await stub.AppendEntries(request)

    async def send_request_vote(self, peer_id, request):
        stub = self.stubs[peer_id]
        return await stub.RequestVote(request)

    async def close(self):
        await asyncio.gather(
            *(channel.close() for channel in self.channels.values())
        )