import grpc
from communication import raft_pb2_grpc
from communication import raft_pb2

class RaftServicer(raft_pb2_grpc.RaftServiceServicer):
    def __init__(self, raft_node):
        self.raft_node=raft_node

    async def AppendEntries(self, request, context):
        print(f"Received AppendEntries from {request.leader_id}")
        print(f"Entries received: {len(request.entries)}")

        success, match_index=self.raft_node.handle_append_entries(request)

        print(f"AppendEntries result: success={success}, match_index={match_index}")

        return raft_pb2.AppendEntriesResponse(
            term=self.raft_node.state.current_term,
            success=True,
            match_index=match_index
        )

    async def RequestVote(self, request, context):
        """
        When the node starts the election, 
        the vote request rpc is calling this function.

        Asks the node to handel the vote request.
        """
        response = self.raft_node.handle_vote_request(request)

        print(
            f"Vote response: term={response.term}, "
            f"vote_granted={response.vote_granted}"
        )

        return response

async def start_server(raft_node, port, host="0.0.0.0"):
    server = grpc.aio.server()

    raft_pb2_grpc.add_RaftServiceServicer_to_server(
        RaftServicer(raft_node),
        server
    )

    server.add_insecure_port(f"{host}:{port}")

    await server.start()

    print(
        f"Node {raft_node.state.node_id}"
        f"running on port {port}"
    )

    # TODO: Starting the timer for the node is tricky. I would like the node to be able to 
    # do it after starting the server and grpc is ready in main() but it's not possible after wait_for_termination()
    # is called so may be we will change it once we start writing main() 
    raft_node.timer_start()

    await server.wait_for_termination()