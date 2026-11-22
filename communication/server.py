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

    await server.wait_for_termination()