from dataclasses import dataclass
from enum import Enum


class NodeRole(str, Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class Operation(str, Enum):
    BOOK = "book"
    CANCEL = "cancel"
    READ = "read"
    NOOP = "noop"