from raft.state import RaftState, NodeRole
from raft.log_entry import LogEntry

class RaftNode:
    def __init__(self, node_id, peers, log_store):
        self.state = RaftState(
            node_id = node_id,
            peers = peers
        )
        self.log_store = log_store

        self.state.current_term = 1

        if node_id == "node1":
            self.state.role = NodeRole.LEADER
            self.state.current_term = 1
            self.state.leader_id = "node1"
        else:
            self.state.role = NodeRole.FOLLOWER
            self.state.current_term = 1
            self.state.leader_id = "node1"

        if self.state.role == NodeRole.LEADER:
            self.state.initialize_leader_state(
                self.log_store.get_last_index()
            )

    def handle_append_entries(self, request):
        if request.term < self.state.current_term:
            return False, self.log_store.get_last_index()

        if request.term > self.state.current_term:
            self.state.current_term = request.term
            self.state.voted_for = None

        self.state.role = self.state.role.FOLLOWER
        self.state.leader_id = request.leader_id

        prev_index = request.prev_log_index
        prev_term = request.prev_log_term

        if prev_index > 0:
            previous_entry = self.log_store.get(prev_index)

            if previous_entry is None:
                return False, self.log_store.get_last_index()

            if previous_entry.term != prev_term:
                return False, self.log_store.get_last_index()

        for incoming in request.entries:
            existing = self.log_store.get(incoming.index)

            if existing is not None:
                if existing.term != incoming.term:

                    if incoming.index <= self.state.commit_index:
                        return False, self.log_store.get_last_index()

                    self.log_store.truncate_from(incoming.index)
                    existing = None

            if existing is None:
                entry = LogEntry(
                    index=incoming.index,
                    term=incoming.term,
                    command_json=incoming.command_json
                )

                self.log_store.append(entry)
        
        last_index = self.log_store.get_last_index()

        self.state.commit_index = min(
            request.leader_commit,
            last_index
        )

        return True, last_index

    async def append_message(self, command_json):        
        ## if self.state.role != NodeRole.LEADER:
        ##    return False

        index = self.log_store.get_last_index() + 1

        entry = LogEntry(
            index=index,
            term=self.state.current_term,
            command_json=command_json
        )

        self.log_store.append(entry)

        for peer in self.state.peers:
            await self.replication.replicate_to_peer(peer)

        return True

