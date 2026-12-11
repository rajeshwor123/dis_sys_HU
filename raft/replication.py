import asyncio
import grpc

from communication import raft_pb2
from raft.state import NodeRole
"""
The leader replicates its logs to the followers.
Also keeps track of what index peers are at.
It also follows the peer responses to keep track.
Happens every time a message is sent and every heartbeat.
"""
class ReplicationManager:
    def __init__(self, state, log_store, network):
        self.state = state
        self.log_store = log_store
        self.network = network
        self._peer_locks = {
            peer: asyncio.Lock()
            for peer in state.peers
        }

    async def replicate_to_peer(self, peer):
        async with self._peer_locks[peer]:
            while self.state.role == NodeRole.LEADER:
                next_idx = self.state.next_index[peer]
                prev_idx = next_idx - 1

                previous_entry = self.log_store.get(prev_idx)
                prev_term = previous_entry.term if previous_entry else 0
                entries = self.log_store.get_from(next_idx)

                request = raft_pb2.AppendEntriesRequest(
                    term=self.state.current_term,
                    leader_id=self.state.node_id,
                    prev_log_index=prev_idx,
                    prev_log_term=prev_term,
                    entries=[
                        raft_pb2.LogEntry(
                            index=entry.index,
                            term=entry.term,
                            command_json=entry.command_json,
                        )
                        for entry in entries
                    ],
                    leader_commit=self.state.commit_index,
                )

                try:
                    response = await self.network.send_append_entries(
                        peer,
                        request,
                    )
                except grpc.aio.AioRpcError as error:
                    print(
                        f"AppendEntries to {peer} failed: {error.code()}"
                    )
                    return False

                if response.term > self.state.current_term:
                    self.state.become_follower(response.term)
                    self.log_store.save_raft_state(
                        self.state.current_term,
                        self.state.voted_for,
                    )
                    return False

                if self.state.role != NodeRole.LEADER:
                    return False

                if response.success:
                    self.state.update_follower_progress(
                        peer,
                        response.match_index,
                    )
                    return True

                if next_idx <= 1:
                    return False

                self.state.next_index[peer] = next_idx - 1

            return False
