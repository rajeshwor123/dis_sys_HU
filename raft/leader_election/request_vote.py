from raft.state import NodeRole
from communication import raft_pb2

class VoteRequest:

    def __init__(self, node):
        self.node = node
    
    def handle_vote_request(self, request: raft_pb2.VoteRequest):
        """
        Handel incomming vote request from peers
        """
        # Reject requests from candidates with an older term
        if request.term < self.node.state.current_term:
            # return the vote decision as grpc vote response payload defined in proto
            return raft_pb2.VoteResponse(
                term=self.node.state.current_term,
                vote_granted=False
            )

        # If the candidate has a newer term, update our term
        if request.term > self.node.state.current_term:
            self.node.state.current_term = request.term
            self.node.state.voted_for = None
            # if vote is requested by a candidate with higher term than we understand than new election
            # has started so we reset our voting rights.
            self.node.state.role = NodeRole.FOLLOWER
            self.node.state.leader_id = None

        last_log_index = (
            self.node.log_store.get_last_index()
            if self.node.log_store is not None
            else 0
        )
        last_log_term = (
            self.node.log_store.get_last_term()
            if self.node.log_store is not None
            else 0
        )
        candidate_is_up_to_date = (
            request.last_log_term > last_log_term
            or (
                request.last_log_term == last_log_term
                and request.last_log_index >= last_log_index
            )
        )
        if not candidate_is_up_to_date:
            return raft_pb2.VoteResponse(
                term=self.node.state.current_term,
                vote_granted=False,
            )

        # Grant a vote if we havent already for this current term.
        # The rule: one vote per candidate per term not one vote per term
        # which means if our vote never reached to the candidate and they comeback 
        # again asking for vote we vote them again
        if (
            self.node.state.voted_for is None
            or self.node.state.voted_for == request.candidate_id
        ):
            self.node.state.voted_for = request.candidate_id
            # Reset election timeout after granting the vote.
            # this prevents multiple nodes racing to do the election
            self.node.timer_reset()

            # print(
            #     f"Node {self.node.state.node_id} granted its vote "
            #     f"to Node {request.candidate_id} for term {request.term}"
            # )

            return raft_pb2.VoteResponse(
                term=self.node.state.current_term,
                vote_granted=True
            )

        else:
            # Reject requests from different candidates if we already voted
            # print(
            #     f"Node {self.node.state.node_id} rejected the vote request "
            #     f"from Node {request.candidate_id}"
            # )

            return raft_pb2.VoteResponse(
                term=self.node.state.current_term,
                vote_granted=False
            )
