# Leader Election

```mermaid
sequenceDiagram
    participant Timer as ElectionTimer (election_timer.py)
    participant Candidate as RaftNode and Election (node.py, election.py)
    participant Network as RaftNetwork stubs (network.py)
    participant Server as RaftServicer (server.py)
    participant Peer as Peer RaftNode and VoteRequest (node.py, request_vote.py)
    participant DB as LogStore (log_store.py)

    Timer-->>Candidate: Election timeout
    Candidate->>Candidate: increment term, become candidate, vote for self
    Candidate->>Candidate: VoteRequest with last log position
    Candidate->>Candidate: term and vote

    loop Each peer
        Candidate->>Network: RequestVote
        Network->>Server: gRPC RequestVote
        Server->>Peer: Handle vote request
        Peer->>DB: Read last log position
        Peer->>Peer: Check term, log freshness, and prior vote
        alt Vote is eligible
            Peer->>Peer: Record candidate vote
            Peer->>DB: Persist term and vote
            Peer->>Peer: Reset election timeout
            Peer-->>Server: Vote granted
        else Vote is not eligible
            Peer-->>Server: Vote rejected
        end
        Server-->>Network: Vote response
        Network-->>Candidate: Vote response
    end

    alt Candidate receives a majority
        Candidate->>Candidate: Become leader and initialize peer progress
        Candidate->>Candidate: Start heartbeats
    else Candidate discovers a higher term
        Candidate->>Candidate: Become follower and persist updated term
    else No majority
        Candidate->>Candidate: Remain candidate until another timeout
    end
```
