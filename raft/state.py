from dataclasses import dataclass, field
from enum import Enum
"""
Defines the roles inside raft.
"""
class NodeRole(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"

"""
Keeps track of node states.
Facilitaes changes in states.
Tracks the log replication progress.
"""
@dataclass
class RaftState:
    node_id: str
    peers: list[str]

    current_term: int = 0
    voted_for: str | None = None
    role: NodeRole = NodeRole.FOLLOWER
    leader_id: str | None = None

    election_in_progress: bool = False

    commit_index: int = 0
    last_applied: int = 0

    next_index: dict[str, int] = field(default_factory=dict)
    match_index: dict[str, int] = field(default_factory=dict)

    def initialize_leader_state(self, last_log_index: int):
        self.role = NodeRole.LEADER
        self.leader_id = self.node_id

        for peer in self.peers:
            self.next_index[peer] = last_log_index + 1
            self.match_index[peer] = 0

    def become_follower(self, term: int):
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None

        self.role = NodeRole.FOLLOWER
        self.leader_id = None
        self.election_in_progress = False
   
    def update_follower_progress(self, peer: str, match_index: int):
        self.match_index[peer] = max(
            self.match_index.get(peer, 0),
            match_index
        )

        self.next_index[peer] = self.match_index[peer] + 1
            
    