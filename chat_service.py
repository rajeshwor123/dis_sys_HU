import json
import grpc


class ChatService:
    def __init__(self, log_store, raft_node, peers, network):
        self.log_store = log_store
        self.raft_node = raft_node
        self.peers = peers
        self.network = network
        self.loop = None

    def set_loop(self, loop):
        self.loop = loop

    def get_users(self):
        users = [
            {
                "id": self.raft_node.state.node_id,
                "status": "ONLINE",
            }
        ]
        users.extend(
            {
                "id": peer_id,
                "status": (
                    "ONLINE"
                    if self.network.is_peer_connected(peer_id)
                    else "OFFLINE"
                ),
            }
            for peer_id in self.peers
        )
        return users

    def get_messages(self):
        messages = []
        commit_index = self.raft_node.state.commit_index
        for entry in self.log_store.get_from(1):
            if entry.index > commit_index:
                break

            try:
                command = json.loads(entry.command_json)
            except json.JSONDecodeError:
                continue

            if command.get("type") == "chat":
                messages.append({
                    "sender": command["sender"],
                    "content": command["content"],
                })
        return messages

    def send_message(self, content):
        content = content.strip()
        if not content or self.loop is None:
            return

        command = json.dumps({
            "type": "chat",
            "sender": self.raft_node.state.node_id,
            "content": content,
        })
        self.loop.call_soon_threadsafe(
            lambda: self.loop.create_task(
                self._submit_message(command)
            )
        )

    async def _submit_message(self, command):
        if await self.raft_node.append_message(command):
            return True

        for peer_id in self.peers:
            try:
                response = await self.network.send_chat_message(
                    peer_id,
                    command,
                )
            except grpc.aio.AioRpcError as error:
                if error.code() not in {
                    grpc.StatusCode.UNAVAILABLE,
                    grpc.StatusCode.DEADLINE_EXCEEDED,
                }:
                    raise
                continue

            if response.accepted:
                return True

        return False
