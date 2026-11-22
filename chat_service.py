import json


class ChatService:
    def __init__(self, log_store, raft_node, peers):
        self.log_store = log_store
        self.raft_node = raft_node
        self.peers = peers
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
            {"id": peer_id, "status": "OFFLINE"}
            for peer_id in self.peers
        )
        return users

    def get_messages(self):
        messages = []
        for entry in self.log_store.get_from(1):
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
                self.raft_node.append_message(command)
            )
        )
