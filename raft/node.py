from raft.leader_election.election_timer import ElectionTimer
from raft.leader_election.election import Election
from raft.node_state import NodeState


class RaftNode:

    def __init__(self, node_id, transport):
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
