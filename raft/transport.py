from raft.leader_election.request_vote import VoteRequest


class Transport:

    def __init__(self, cluster_nodes):
        self.cluster_nodes = cluster_nodes

    def send_request_vote(self, target_id, request):
        """
        takes the id of target node, and request as RequestVoteRequest object 
        """
        # Find the destination node in our local simulation
        target_node = self.cluster_nodes[target_id]

        # Simulate sending a RequestVote RPC
        vote_request = VoteRequest(target_node)

        # Return the receiver's RPC (yet to be implimented) response
        return vote_request.handle_vote_request(request)
