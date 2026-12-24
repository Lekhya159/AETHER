"""Exponential backoff and a circuit breaker."""

import random
import time
from collections.abc import Callable


def backoff(attempt: int, base: float, maximum: float) -> float:
    """Delay with full jitter for a zero-based attempt."""
    return random.uniform(base / 10, min(maximum, base * 2 ** min(attempt, 30)))


class CircuitOpenError(Exception):
    pass


class CircuitBreaker:
    """Opens after `threshold` consecutive failures; one probe after `cooldown`."""

    def __init__(self, threshold: int = 5, cooldown: float = 5.0,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.threshold, self.cooldown, self.clock = threshold, cooldown, clock
        self.failures = 0
        self.opened_at: float | None = None
        self.probing = False

    @property
    def state(self) -> int:
        """0 closed, 1 open, 2 half-open."""
        if self.opened_at is None:
            return 0
        return 2 if self.probing else 1

    def check(self) -> None:
        if self.opened_at is None:
            return
        if self.probing or self.clock() - self.opened_at < self.cooldown:
            raise CircuitOpenError()
        self.probing = True

    def success(self) -> None:
        self.failures, self.opened_at, self.probing = 0, None, False

    def failure(self) -> None:
        self.failures += 1
        if self.probing or self.failures >= self.threshold:
            self.opened_at, self.probing = self.clock(), False
