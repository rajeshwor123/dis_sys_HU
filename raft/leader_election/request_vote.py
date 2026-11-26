from raft.node_state import NodeState
from raft.leader_election.message import VoteRequestPayload
from raft.leader_election.message import VoteResponsePayload

class VoteRequest:

    def __init__(self, node):
        self.node = node
    
    def handle_vote_request(self, request: VoteRequestPayload) -> VoteResponsePayload:

        # Reject requests from candidates with an older term
        if request.term < self.node.current_term:
            return VoteResponsePayload(
                term = self.node.current_term,
                vote_granted = False
            )

        # If the candidate has a newer term, update our term
        if request.term > self.node.current_term:
            self.node.current_term = request.term
            self.node.voted_for = None
            # if vote is requested by a candidate with higher term than we understand than new election
            # has started so we reset our voting rights.
            self.node.state = NodeState.FOLLOWER

        # Grant a vote if we havent already for this current term.
        # The rule one vote per candidate per term not one vote per term
        # which means if our vote never reached to the candidate and they comeback again asking for vote
        # we give vote them again
        if (
            self.node.voted_for is None
            or self.node.voted_for == request.candidate_id
        ):
            self.node.voted_for = request.candidate_id
            # Reset election timeout after granting the vote.
            # this prevents multiple nodes racing to do the election
            self.node.election_timer.reset()

            print(
                f"Node {self.node.node_id} granted its vote "
                f"to Node {request.candidate_id} for term {request.term}"
            )

            return VoteResponsePayload(
                term = self.node.current_term,
                vote_granted = True
            )

        else:
            # Reject requests from different candidates if we already voted
            print(
                f"Node {self.node.node_id} rejected the vote request "
                f"from Node {request.candidate_id}"
            )

            return VoteResponsePayload(
                term = self.node.current_term,
                vote_granted = False
            )
