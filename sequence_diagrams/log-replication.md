# Log Replication

```mermaid
sequenceDiagram
    participant Leader as Leader RaftNode (node.py)
    participant LeaderDB as Leader LogStore (log_store.py)
    participant Replication as ReplicationManager (replication.py)
    participant Network as RaftNetwork (network.py)
    participant Server as RaftServicer (server.py)
    participant Follower as Follower RaftNode (node.py)
    participant FollowerDB as Follower LogStore (log_store.py)

    opt New message submitted
        Leader->>LeaderDB: Append message to local log
    end

    loop Heartbeat or log update
        Leader->>Replication: replicate_to_peer(peer)
        Replication->>LeaderDB: Check follower next index
        Replication->>Network: send_append_entries(AppendEntries)
        Network->>Server: gRPC AppendEntries
        Server->>Follower: handle_append_entries                    
        Follower->>Follower: Check term and previous log position

        alt Log matches
            opt New entries included
                Follower->>FollowerDB: Append or resolve log entries
            end
            Follower->>Follower: Advance commit index and reset election timeout
            Follower-->>Server: Success and match index
        else Log does not match
            Follower-->>Server: Reject with current log position
        end

        Server-->>Network: AppendEntries response
        Network-->>Replication: AppendEntries response
        alt Replication succeeds
            Replication->>Replication: Update follower progress
        else Log mismatch
            Replication->>Replication: Back up next index and retry
        end
    end

    alt A majority has replicated the new message
        Leader->>Leader: Advance commit index
        Leader->>Replication: Replicate updated commit index
        Replication->>Network: AppendEntries(leader_commit)
        Network->>Server: gRPC AppendEntries
        Server->>Follower: Update follower commit index
    else No majority
        Note over Leader,Follower: The message remains uncommitted.
    end
```
