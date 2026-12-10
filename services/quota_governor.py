from __future__ import annotations
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
import time

class Plan(str, Enum):
    STANDARD = "STANDARD"
    PRIME = "PRIME"

TARIFFS = {
    Plan.STANDARD: {"data": (5, 50, 5000), "transactions": (10, 200, 100000), "user": (10, 200, 100000)},
    Plan.PRIME: {"data": (10, 500, 500000), "transactions": (10, 500, 500000), "user": (10, 500, 500000)},
}
class Priority(str, Enum):
    P0_EXIT_CANCEL = "P0_EXIT_CANCEL"
    P1_PROTECTIVE_SL = "P1_PROTECTIVE_SL"
    P2_NEW_ENTRY = "P2_NEW_ENTRY"
PRIORITY_CEILINGS = {Priority.P0_EXIT_CANCEL: .85, Priority.P1_PROTECTIVE_SL: .80, Priority.P2_NEW_ENTRY: .65}

@dataclass
class Window:
    limit: int
    seconds: float
    events: deque = field(default_factory=deque)
    def prune(self, now):
        while self.events and now - self.events[0] >= self.seconds:
            self.events.popleft()

@dataclass
class RestQuotaGovernor:
    plan: Plan
    max_429_before_entry_halt: int = 2
    daily_used: dict = field(default_factory=lambda: {"data": 0, "transactions": 0, "user": 0})
    windows: dict = field(default_factory=dict)
    consecutive_429: int = 0
    backoff_until: float = 0.0
    suspended_scans: bool = False
    def __post_init__(self):
        if self.max_429_before_entry_halt < 1:
            raise ValueError("max_429_before_entry_halt must be >= 1")
        for category, (sec, minute, _day) in TARIFFS[self.plan].items():
            self.windows[(category, 1)] = Window(sec, 1.0)
            self.windows[(category, 60)] = Window(minute, 60.0)
    def reserve(self, category: str, priority: Priority, now: float | None = None) -> bool:
        if category not in TARIFFS[self.plan]:
            raise ValueError("unknown quota category")
        current = time.monotonic() if now is None else now
        if current < self.backoff_until and priority != Priority.P0_EXIT_CANCEL:
            return False
        if self.suspended_scans and priority == Priority.P2_NEW_ENTRY:
            return False
        daily_limit = TARIFFS[self.plan][category][2]
        if self.daily_used[category] + 1 > int(daily_limit * PRIORITY_CEILINGS[priority]):
            return False
        one, minute = self.windows[(category, 1)], self.windows[(category, 60)]
        one.prune(current); minute.prune(current)
        if len(one.events) >= one.limit or len(minute.events) >= minute.limit:
            return False
        one.events.append(current); minute.events.append(current)
        self.daily_used[category] += 1
        return True
    def on_http_429(self, eligible_read: bool, now: float | None = None) -> dict:
        current = time.monotonic() if now is None else now
        self.consecutive_429 += 1
        self.suspended_scans = True
        delay = min(60.0, 2.0 ** min(self.consecutive_429 - 1, 6)) if eligible_read else 0.0
        self.backoff_until = max(self.backoff_until, current + delay)
        return {"backoff_seconds": delay, "entry_halt": self.consecutive_429 >= self.max_429_before_entry_halt,
                "suspended_scans": True, "p0_preserved": True}
    def on_successful_read(self):
        self.consecutive_429 = 0
        self.suspended_scans = False

@dataclass
class WebSocketHealth:
    data_subscription_limit: int
    general_socket_limit: int
    symbols: set = field(default_factory=set)
    general_connections: int = 0
    reconnect_attempts: int = 0
    last_tick_monotonic: float | None = None
    def subscribe(self, symbol: str) -> bool:
        if symbol in self.symbols: return True
        if len(self.symbols) >= self.data_subscription_limit: return False
        self.symbols.add(symbol); return True
    def set_general_connections(self, count: int) -> bool:
        if count < 0: raise ValueError("connection count cannot be negative")
        self.general_connections = count
        return count <= self.general_socket_limit
    def tick(self, now: float | None = None):
        self.last_tick_monotonic = time.monotonic() if now is None else now
    def stale(self, now: float | None = None, threshold_seconds: float = 5.0) -> bool:
        current = time.monotonic() if now is None else now
        if self.last_tick_monotonic is None:return True
        age=current-self.last_tick_monotonic
        return age<0 or age>threshold_seconds
