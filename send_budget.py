"""Per-second message budget for outgoing Telegram sends.

Telegram charges one message per album item: a ``copyMessages`` call with ten
items still delivers ten messages. Pacing per API call therefore let a burst of
albums push well past the ~30 msg/s ceiling, so this budget counts messages
rather than calls. It is a separate module to keep it testable without the
bot's environment variables.
"""

import asyncio
import time

MESSAGE_RATE = 20.0   # messages per second we allow ourselves
MESSAGE_BURST = 20.0  # tokens available for an immediate burst
MIN_INTERVAL = 0.15   # minimum spacing between two API calls


class TelegramPaused(RuntimeError):
    """Raised when a long Telegram flood wait is armed while waiting."""

    def __init__(self, retry_after):
        try:
            self.retry_after = max(0, int(retry_after))
        except (TypeError, ValueError):
            self.retry_after = 0
        super().__init__(f"Telegram sends paused for {self.retry_after}s")


def message_weight(payload):
    """How many Telegram messages a Bot API call will actually deliver."""
    if not isinstance(payload, dict):
        return 1
    for key in ("message_ids", "messageIds"):
        ids = payload.get(key)
        if isinstance(ids, (list, tuple)) and ids:
            return len(ids)
    media = payload.get("media")
    if isinstance(media, (list, tuple)) and media:
        return len(media)
    return 1


class SendBudget:
    """Token bucket whose tokens are Telegram messages, not API calls."""

    def __init__(self, rate=MESSAGE_RATE, burst=MESSAGE_BURST, min_interval=MIN_INTERVAL):
        self.rate = float(rate)
        self.burst = float(burst)
        self.min_interval = float(min_interval)
        self.tokens = self.burst
        self.stamp = 0.0
        self.last_send_at = 0.0
        self.lock = asyncio.Lock()
        self.clock = time.monotonic

    def _refill(self, now, capacity):
        stamp = self.stamp or now
        self.tokens = min(capacity, self.tokens + (now - stamp) * self.rate)
        self.stamp = now

    async def spend(self, weight=1, pause_check=None):
        """Block until the budget covers ``weight`` messages, then charge it."""
        weight = max(1, int(weight))
        async with self.lock:
            # A single call can exceed the steady-state burst (Telegram caps
            # albums at 10, but keep this safe for any weight).
            capacity = float(max(self.burst, weight))
            now = self.clock()
            self._refill(now, capacity)
            while self.tokens < weight:
                deficit = weight - self.tokens
                await asyncio.sleep(max(0.01, min(deficit / self.rate, 5.0)))
                now = self.clock()
                self._refill(now, capacity)
                if pause_check is not None:
                    remaining = pause_check()
                    if remaining:
                        raise TelegramPaused(remaining)
            self.tokens -= weight
            delay = self.min_interval - (self.clock() - self.last_send_at)
            if delay > 0:
                await asyncio.sleep(delay)
            self.last_send_at = self.clock()
