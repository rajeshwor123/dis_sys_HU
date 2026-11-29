import grpc
from communication import raft_pb2_grpc
from communication import raft_pb2

class RaftServicer(raft_pb2_grpc.RaftServiceServicer):
    def __init__(self, raft_node):
        self.raft_node=raft_node

    async def AppendEntries(self, request, context):
        if request.entries:
            print(f"Received AppendEntries from {request.leader_id}")
            print(f"Entries received: {len(request.entries)}")

        success, match_index=self.raft_node.handle_append_entries(request)

        if request.entries or not success:
            print(f"AppendEntries result: success={success}, match_index={match_index}")

        return raft_pb2.AppendEntriesResponse(
            term=self.raft_node.state.current_term,
            success=success,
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

    async def SubmitChat(self, request, context):
        accepted = await self.raft_node.append_message(request.command_json)
        return raft_pb2.ChatResponse(accepted=accepted)

async def start_server(raft_node, port, host="0.0.0.0"):
    server = grpc.aio.server()

    raft_pb2_grpc.add_RaftServiceServicer_to_server(
        RaftServicer(raft_node),
        server
    )

    server.add_insecure_port(f"{host}:{port}")

    try:
        await server.start()

        print(
            f"Node {raft_node.state.node_id}"
            f"running on port {port}"
        )

        raft_node.timer_start()
        await server.wait_for_termination()
    finally:
        await raft_node.shutdown()
        await server.stop(0)