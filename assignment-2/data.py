from datetime import timezone, datetime
from dataclasses import dataclass

@dataclass
class DepositEvent:
    user_id: str
    amount: int

@dataclass
class WithdrawEvent:
    user_id: str
    amount: int

banking_data = [
    DepositEvent('alice', 10),
    WithdrawEvent('bob', 10),
    WithdrawEvent('alice', -10),
    DepositEvent('bob', 20)
]

food_data = [
    ('0000a', 'bread',1),
    ('0000b','bread',2),
    ('0000c','bun',3),
    ('0000d','bread',-2),
    ('0000e','bun',-1),
    ('0000f','bread',-3),
    ('00010','bun',-2),
    ('00011','bread',4),
    ('00012','bun',-2),
    ('00013','bread',-3),
    ('00014','rice',3),
    ('00015','bun',-2),
    ('00016','bread',-7),
    ('00017','rice',-5)
]
subscriber_data = [
    ("alice", 30, datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)),
    ("bob", -3, datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)),
    ("bob", 48, datetime(2025, 1, 1, 12, 34, 2, tzinfo=timezone.utc)),
    ("bob", 12, datetime(2025, 1, 2, 0, 0, 3, tzinfo=timezone.utc)),
    ("alice", 4, datetime(2025, 1, 2, 0, 0, 0, tzinfo=timezone.utc)),
]

viewership_data = [
    ("bob", 15, datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)),
    ("alice", 12, datetime(2025, 1, 1, 0, 5, 0, tzinfo=timezone.utc)),
    ("bob", 30, datetime(2025, 1, 1, 12, 34, 56, tzinfo=timezone.utc)),
    ("bob", 15, datetime(2025, 1, 2, 4, 0, 0, tzinfo=timezone.utc)),
    ("alice", 20, datetime(2025, 1, 2, 12, 0, 0, tzinfo=timezone.utc)),
]
