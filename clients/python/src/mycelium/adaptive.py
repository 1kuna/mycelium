"""Observation pacing and transfer evidence, independent of wall-clock budgets."""
import datetime
import email.utils
import random
import sys

# RFC 6298 sections 2.1/2.4: initial/minimum TCP retransmission period.
# Fast failures do not measure recovery time. Permit one transport recovery
# period without a server signal; slower observed service can extend it.
RECOVERY_PERIOD = 1.0
# RFC 6298 section 2.5: a maximum retransmission timer is at least 60 seconds.
MAX_RETRANSMISSION_PERIOD = 60.0


def retry_after(value, now):
    try:
        if value.isdigit():
            return max(0, int(value))
        parsed = email.utils.parsedate_to_datetime(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        return max(0, parsed.timestamp() - now)
    except (AttributeError, ValueError, TypeError, OverflowError):
        return 0


class Pace:
    def __init__(self, floor=0, jitter=None):
        self.cost = self.delay = floor
        self.jitter = jitter or random.random

    def observe(self, elapsed, changed=False):
        elapsed = max(elapsed, sys.float_info.epsilon)
        self.cost = (self.cost + elapsed) / 2 if self.cost else elapsed
        self.delay = self.cost if changed or not self.delay else min(sys.float_info.max / 2, max(self.cost, self.delay)) * 2

    def next(self, now, event=None, error=None):
        delay = self.delay
        if error is not None:
            # Failure history is not evidence of current server pressure.
            # Follow the latest not-before signal. Without it, a fast failure
            # must not drive probes faster than transport recovery permits.
            return (getattr(error, "retry_after", 0) or max(self.cost, RECOVERY_PERIOD)) * (1 + self.jitter())
        if event is not None and event > now:
            delay = min(delay, max(self.cost, (event - now) / 2))
        return delay


class Backoff:
    """Retries of one operation after failures with no progress between them.

    Without a server signal the first retry waits one recovery period and each
    further failure doubles it, never past the measured cost of the work since
    the operation's last progress. One lost reply late in a long upload is then
    retried within seconds, not after a pause as long as the upload (#2164).
    Retry-After stays authoritative; jitter spreads contenders.
    """
    def __init__(self, jitter=None):
        self.failures = 0
        self.jitter = jitter or random.random

    def progress(self):
        self.failures = 0

    def next(self, error, cost):
        self.failures += 1
        signal = getattr(error, "retry_after", 0)
        if signal:
            return signal
        limit = max(RECOVERY_PERIOD, cost)
        delay = RECOVERY_PERIOD
        for _ in range(1, self.failures):
            if delay >= limit:
                break
            delay *= 2
        delay = min(delay, limit)
        return delay * (1 + min(1, max(0, self.jitter())))


class Progress:
    """The slowest observed byte cost and gap allow four periods of jitter.

    Before two wire observations only the owner's timeout can judge a stall.
    Total transfer duration never enters the decision.
    """
    def __init__(self):
        self.gap = self.per_byte = 0
        self.seen = False
        self.period = None
        self.count = 0

    def record(self, now, elapsed, count, waited):
        if count <= 0:
            return
        self.count += count
        if not waited:
            return
        if self.period is not None:
            elapsed = now - self.period
        self.observe(elapsed, self.count)
        self.period, self.count = now, 0

    def observe(self, elapsed, count):
        if count > 0:
            if not self.seen:
                self.seen = True
                return
            self.gap = max(self.gap, elapsed)
            self.per_byte = max(self.per_byte, elapsed / count)

    def window(self, count):
        # Buffered readiness events can be microseconds apart. Allow a
        # retransmission before declaring the next wire gap a stall.
        measured = 4 * max(self.gap, self.per_byte * count)
        return max(RECOVERY_PERIOD, measured) if measured else None
