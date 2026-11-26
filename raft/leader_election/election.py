from raft.node_state import NodeState
from raft.leader_election.message import VoteRequestPayload


class Election:

    def __init__(self, node, transport):
        self.node = node
        self.transport = transport
        self.cluster_size = len(self.transport.cluster_nodes)

    def start_election(self):

        # Increment the current term.
        self.node.current_term += 1

        # Become a candidate.
        self.node.state = NodeState.CANDIDATE

        # Vote for itself.
        self.node.voted_for = self.node.node_id

        # Count our own vote.
        votes_received = 1

        print(
            f"Node {self.node.node_id} started an election "
            f"for term {self.node.current_term}"
        )

        # Create a RequestVote message for this election.
        request = VoteRequestPayload(
            term=self.node.current_term,
            candidate_id=self.node.node_id
        )

        # Request votes from every other node.
        for target_id in self.transport.cluster_nodes:

            # Skip ourselves because we already voted for ourselves.
            if target_id == self.node.node_id:
                continue

            # give the request to the transport handler along with our id
            # the response should be RequestVoteResponse class
            response = self.transport.send_request_vote(
                target_id = target_id,
                request = request 
            )

            # Check whether the receiver has a newer term
            # in this case the vote will have been rejected and 
            # the node will also have sent higher term value in response
            if response.term > self.node.current_term:
                # Update our term and step down to follower
                # this node stays quite and the timeout of the higer term node will
                # make it start it's own election
                self.node.current_term = response.term
                self.node.voted_for = None
                self.node.state = NodeState.FOLLOWER

                print(
                    f"Node {self.node.node_id} discovered a higher term. "
                    "Stepping down to FOLLOWER."
                )
                return

            # Count the vote if it was granted.
            if response.vote_granted:
                votes_received += 1

        # Calculate the number of votes required for a majority.
        majority = self.cluster_size // 2 + 1

        if votes_received >= majority:

            # Become leader after receiving a majority.
            self.node.state = NodeState.LEADER

            print(
                f"Node {self.node.node_id} became LEADER "
                f"for term {self.node.current_term}"
            )

        else:
            print(
                f"Node {self.node.node_id} failed to get a majority. "
                f"Votes: {votes_received}/{self.cluster_size}"
            )
