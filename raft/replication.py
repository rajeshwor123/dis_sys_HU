from communication import raft_pb2

class ReplicationManager:
    def __init__(self, state, log_store, network):
        self.state = state
        self.log_store = log_store
        self.network = network

    async def replicate_to_peer(self, peer):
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
                    index=e.index,
                    term=e.term,
                    command_json=e.command_json
                )
                for e in entries
            ],
            leader_commit=self.state.commit_index
        )

        response = await self.network.send_append_entries(
            peer, request
        )

        if response.term > self.state.current_term:
            self.state.become_follower(response.term)
            return False

        if response.success:
            self.state.update_follower_progress(
                peer, response.match_index
            )
            return True

        self.state.next_index[peer] = max(
            1,
            self.state.next_index[peer] - 1
        )

        return False
