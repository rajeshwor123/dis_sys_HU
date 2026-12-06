from raft.state import NodeRole
from communication import raft_pb2
import grpc


class Election:

    def __init__(self, node, peers, stubs, req_timeout=1.0):
        """
        peers is a dict: {str node_id: str address}
        stubs are the grpc objects with which we can do
        rpc to other nodes.
        """
        self.node = node
        self.peers = peers
        self.stubs = stubs
        self.cluster_size = len(self.peers) + 1
        self.req_timeout = req_timeout

    async def start_election(self):
        """
        Logic for requesting vote
        """
        # clear knowledge of previous leader
        self.node.state.leader_id = None

        # Increment the current term.
        self.node.state.current_term += 1

        # Become a candidate.
        self.node.state.role = NodeRole.CANDIDATE

        # Vote for itself.
        self.node.state.voted_for = self.node.state.node_id
        self.node.persist_raft_state()

        # Count our own vote.
        votes_received = 1

        print(
            f"Node {self.node.state.node_id} started an election "
            f"for term {self.node.state.current_term}"
        )

        # using grpc generated module create request payload
        # the structure of the request payload is written in the proto file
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
        request = raft_pb2.VoteRequest(
            term=self.node.state.current_term,
            candidate_id=str(self.node.state.node_id),
            last_log_index=last_log_index,
            last_log_term=last_log_term,
        )

        # Request votes from every other node.
        for target_id in self.peers:

            # Skip ourselves because we already voted for ourselves.
            if target_id == str(self.node.state.node_id):
                continue

            # using grpc now we call the RequestVote procedure directly on the remote node
            try:
                response = await self.stubs[target_id].RequestVote(
                    request,
                    timeout=self.req_timeout,
                )

            except grpc.aio.AioRpcError as error:
                print(f"RequestVote to {target_id} failed: {error.code()}")
                continue

            # Check whether the receiver has a newer term
            # in this case the vote will have been rejected and 
            # the node will also have sent higher term value in response
            if response.term > self.node.state.current_term:
                # Update our term and step down to follower
                # this node stays quite and the timeout of the higer term node will
                # make it start it's own election
                self.node.state.become_follower(response.term)
                self.node.persist_raft_state()

                print(
                    f"Node {self.node.state.node_id} discovered a higher term. "
                    "Stepping down to FOLLOWER.\n\n"
                )
                return

            if (
                self.node.state.role != NodeRole.CANDIDATE
                or self.node.state.current_term != request.term
            ):
                return

            # Count the vote if it was granted.
            if response.vote_granted:
                votes_received += 1

        if (
            self.node.state.role != NodeRole.CANDIDATE
            or self.node.state.current_term != request.term
        ):
            return

        # Calculate the number of votes required for a majority.
        majority = self.cluster_size // 2 + 1

        if votes_received >= majority:

            # Become leader after receiving a majority.
            self.node.state.initialize_leader_state(last_log_index)
            self.node.start_heartbeats()

            print(
                f"Node {self.node.state.node_id} became LEADER "
                f"for term {self.node.state.current_term} \n\n"
            )

        else:
            print(
                f"Node {self.node.state.node_id} failed to get a majority. "
                f"Votes: {votes_received}/{self.cluster_size}\n\n"
            )

        self.node.state.election_in_progress = False
        return