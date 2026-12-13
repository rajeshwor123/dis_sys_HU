# Main Chat

```mermaid
sequenceDiagram
    actor User
    participant Main as client.py
    participant UI as TerminalUI (terminal_ui.py)
    participant Chat as ChatService (chat_service.py)
    participant Node as RaftNode (node.py)
    participant Timer as ElectionTimer (election_timer.py)
    participant DB as LogStore (log_store.py)
    participant Replication as ReplicationManager (replication.py)
    participant Network as RaftNetwork (network.py)
    participant Server as RaftServicer (server.py)
    participant Peer as Peer RaftNode (node.py)
    participant PeerDB as Peer LogStore (log_store.py)

    User->>Main: Start app 
    Main->>Main: Read config.toml
    Main->>DB: Estabilish DB coonnection
    Main->>Node: Create Raft node
    Main->>Network: Create peer network channels
    Main->>Server: Start local gRPC server
    Server->>Node: Start election timer
    Node->>Timer: timer_start()
    Main->>UI: Start terminal UI

    par Send a message
        User->>UI: Enter message
        UI->>Chat: ChatService.send_message(content)
        Chat->>Chat: Create chat message
        alt Local node is leader
            Chat->>Node: RaftNode.append_message(message)
            Node->>DB: LogStore.append(entry)
            Node->>Replication: Replicate to peers
            Replication->>Network: send_append_entries
            Network->>Server: gRPC AppendEntries
            Server->>Peer: RaftNode.handle_append_entries
            Peer->>PeerDB: Replicated entry
            Peer-->>Server: AppendEntries response
            Server-->>Network: AppendEntries response
            Network-->>Replication: Replication result
            Replication-->>Node: Peer results
            Node-->>Chat: Accepted if a majority acknowledges
        else Local node is follower
            Chat->>Network: send_chat_message(message)
            Network->>Server: gRPC SubmitChat
            Server->>Peer: RaftNode.append_message(message)
            Peer->>Peer: Accept if leader
            Peer-->>Server: Accepted or rejected
            Server-->>Network: Chat response
            Network-->>Chat: Chat response
        end
    and Fetch messages for display
        UI->>Chat: ChatService.get_messages()
        Chat->>Node: Read local commit index
        Chat->>DB: LogStore.get_from(1)
        DB-->>Chat: Log entries
        Chat->>Chat: Refresh chat messages
        Chat-->>UI: Send messages to UI
        UI-->>User: Render chat
    end
```
