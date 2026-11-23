from dataclasses import dataclass


@dataclass
class VoteRequestPayload:
    # The term of the candidate requesting the vote.
    term: int

    # The ID of the candidate requesting the vote.
    candidate_id: int


@dataclass
class VoteResponsePayload:
    # The current term of the node responding to the request.
    term: int

    # Indicates whether the node granted its vote.
    vote_granted: bool
