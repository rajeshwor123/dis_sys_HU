from raft.state import RaftState, NodeRole
from raft.log_entry import LogEntry
from raft.leader_election.election_timer import ElectionTimer
from raft.leader_election.election import Election
from raft.node_state import NodeState

class RaftNode:
    def __init__(self, node_id, peers, log_store, transport):
        self.state = RaftState(
            node_id = node_id,
            peers = peers
        )
        self.log_store = log_store

        self.state.current_term = 1
        self.node_id = node_id
        self.current_term = 0
        self.voted_for = None
        self.state = NodeState.FOLLOWER

        # a node owns it's own election procedure
        self.election = Election(self, transport)

        # on creation, node also defines it's election timer
        # but the timer doesn't begin just yet because 
        # we might want to first create all the nodes and then start them at once
        self.election_timer = ElectionTimer(
            on_timeout=self._handle_election_timeout
        )

        """ if node_id == "node1":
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
            ) """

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

    # start the node 
    def start(self):
        # timer begins
        self.election_timer.start()

    # stop the node
    # this function will only be used when the node is getting decomissioned
    # need to kill any background threds then
    # other wise in normal operation a node only resets, there is no need 
    # for the counter to ever stop.
    def stop(self):
        self.election_timer.stop()

    # the function the timer thred needs to execute when the time runs out
    def _handle_election_timeout(self):
        # of course if we are already the leader then just reset the clock don't do anything
        if self.state == NodeState.LEADER:
            return

        self.election.start_election()