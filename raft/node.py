import asyncio
from raft.state import RaftState, NodeRole
from raft.log_entry import LogEntry
from raft.leader_election.election_timer import ElectionTimer
from raft.leader_election.election import Election
from raft.leader_election.request_vote import VoteRequest
from raft.heartbeat import Heartbeat
from raft.replication import ReplicationManager

class RaftNode:
    def __init__(self,
        node_id,
        network,
        min_timeout=1, 
        max_timeout=5,
        peers = None,
        log_store = None,
        req_timeout=1.0):

        self.state = RaftState(
            node_id = node_id,
            # accessing the peers from the raft 
            # networks as opposed to passing the peers list directly

            # TODO: design the raft network later such that creating node 
            #   automatically adds it the peer list
            peers = list(network.peers.keys())
        )
        self.log_store = log_store
        if self.log_store is not None:
            current_term, voted_for = self.log_store.get_raft_state()
            last_log_term = self.log_store.get_last_term()
            if last_log_term > current_term:
                current_term = last_log_term
                voted_for = None
            self.state.current_term = current_term
            self.state.voted_for = voted_for
            self.persist_raft_state()

        self.replication = (
            ReplicationManager(self.state, log_store, network)
            if log_store is not None
            else None
        )
        self.heartbeat = Heartbeat(self.state, self.replication)

        self.vote_request_handler = VoteRequest(self)

        # a node owns it's own election procedure
        self.election = Election(self, 
                        peers = network.peers, 
                        stubs = network.stubs,
                        req_timeout=req_timeout,
                        )
        
        # this is for handling the election timeout election start function
        self.loop = asyncio.get_running_loop()

        # on creation, node also defines it's election timer
        # but the timer doesn't begin just yet because 
        # we might want to first create all the nodes and then start them at once
        self.election_timer = ElectionTimer(
            on_timeout=self._handle_election_timeout,

            # election timeout will be choosen randomly between following range
            min_timeout=min_timeout, 
            max_timeout=max_timeout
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

        previous_term = self.state.current_term
        self.state.become_follower(request.term)
        if self.state.current_term > previous_term:
            self.persist_raft_state()
        self.state.leader_id = request.leader_id
        self.timer_reset()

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

        self.state.commit_index = max(
            self.state.commit_index,
            min(request.leader_commit, last_index),
        )

        return True, last_index

    async def append_message(self, command_json):
        if (
            self.state.role != NodeRole.LEADER
            or self.log_store is None
            or self.replication is None
        ):
            return False

        term = self.state.current_term
        index = self.log_store.get_last_index() + 1

        entry = LogEntry(
            index=index,
            term=self.state.current_term,
            command_json=command_json
        )

        self.log_store.append(entry)

        results = await asyncio.gather(
            *(
                self.replication.replicate_to_peer(peer)
                for peer in self.state.peers
            )
        )

        if self.state.role != NodeRole.LEADER or self.state.current_term != term:
            return False

        successful_peers = [
            peer
            for peer, success in zip(self.state.peers, results)
            if success
        ]
        majority = (len(self.state.peers) + 1) // 2 + 1
        if len(successful_peers) + 1 < majority:
            return False

        self.state.commit_index = max(self.state.commit_index, index)
        await asyncio.gather(
            *(
                self.replication.replicate_to_peer(peer)
                for peer in successful_peers
            )
        )
        return True

    def start_heartbeats(self):
        self.heartbeat.start()

    def persist_raft_state(self):
        if self.log_store is not None:
            self.log_store.save_raft_state(
                self.state.current_term,
                self.state.voted_for,
            )

    def timer_start(self):
        """
        Start the timer thread
        """
        self.election_timer.start()

    def timer_reset(self):
        """
        Reset the timer
        """
        self.election_timer.reset()

    def timer_stop(self):
        """
        stop the node this function will only be used when the 
        node is getting decomissioned

        need to kill any background threds then other wise in normal 
        operation a node only resets, there is no need 
        for the counter to ever stop.
        """
        self.election_timer.stop()

    async def shutdown(self):
        self.timer_stop()
        await self.heartbeat.stop()

    def _handle_election_timeout(self):
        """
        the function the timer thred needs to execute when the time runs out

        This looks a little complicated because start_election is asynchronous operation
        because grpc responses takes time but timer function _run() that calls this handle 
        runs in a seprate thread, so when the async function gets called from a seprate thread
        it doesn't run but creates a corouutine object.
        """
        if self.state.role == NodeRole.LEADER:
            return

        # The timer thread doesn't wait for the election to complete before it starts counting again
        # stop new election being started before old one isn't finished
        # also set some timeout in election request to prevent forever wait
        if self.state.election_in_progress:
            return

        self.state.election_in_progress = True

        coroutine = self.election.start_election()
        try:
            future = asyncio.run_coroutine_threadsafe(coroutine, self.loop)
        except RuntimeError as error:
            coroutine.close()
            self.state.election_in_progress = False
            print(f"Could not schedule election: {error}")
            return

        future.add_done_callback(self._handle_election_result)

    def _handle_election_result(self, future):
        if future.cancelled():
            self.state.election_in_progress = False
            return

        error = future.exception()
        if error is not None:
            self.state.election_in_progress = False
            print(
                f"Node {self.state.node_id} election failed: {error!r}"
            )
    
    def handle_vote_request(self, request):
        """
        The node receives a vote request payload
        """
        response = self.vote_request_handler.handle_vote_request(request)
        self.persist_raft_state()
        return response

    async def start_election(self):
        """
        start the voting
        """
        await self.election.start_election()