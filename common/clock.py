"""
USAGE
-----
Create ONE clock per process, next to where you set up logging:

    from common.clock import LamportClock
    clock = LamportClock(owner="manager")

Then at the message touch points:

    # manager dispatching a job to a worker
    job.lamport = clock.send()

    # worker receiving that job
    clock.recv(job.lamport)
    ack.lamport = clock.send()

    # manager receiving a result report
    clock.recv(report.lamport)

    # anywhere: read the current value (never advances it)
    print(f"handled at lamport={clock.value}")

Rule of thumb: tick/send/recv advance the clock; .value only reads it.

PHASE 2 ADDITIONS (below)
-------------------------
HybridClock               - second clock: stamps carry real time + order
                            counter (for notebook notes, debugging,
                            dashboard - NOT for gRPC fields).
order_key/happens_before  - compare (number, name) stamps safely.
mono_now/wall_now         - one official doorway to each clock.
SkewWatchdog              - warn when the wall clock was shifted;
                            start() runs the check in the background.
clock control file        - wall_now can be offset by a small file
                            (skew_clock.sh demo, no special permissions).
"""

# -------------------------------------------------------------
# ADDITION 1: imports.  logging = print warnings; time = read the
# two clocks (stopwatch + wall watch). threading was already here.
# config = the shared noticeboard (which control file to read, if any).
# -------------------------------------------------------------
import logging
import threading
import time

from common import config

log = logging.getLogger(__name__)


class LamportClock:
    """A single, thread-safe Lamport logical clock."""

    def __init__(self, owner=""):
        """owner: a name for debugging, e.g. "manager" or "worker-1"."""
        self.owner = owner
        self._value = 0
        self._lock = threading.Lock()

    def tick(self) -> int:
        """A local event just happened: advance by 1, return new value."""
        with self._lock:
            self._value += 1
            return self._value

    def send(self) -> int:
        """About to send a message: advance by 1 and take the stamp
        that goes INTO the message's `lamport` field."""
        return self.tick()

    def recv(self, remote: int) -> int:
        """A message arrived carrying stamp `remote`: merge it and
        advance. Returns the new local value."""
        with self._lock:
            self._value = max(self._value, remote) + 1
            return self._value

    @property
    def value(self) -> int:
        """Current value WITHOUT advancing it. Safe to read anywhere."""
        with self._lock:
            return self._value

    # ---------------------------------------------------------
    # ADDITION 2: the only change inside this class - a stamp that
    # pairs the number with the owner's name so ties can be broken.
    # Everything above is untouched phase-1 code.
    # ---------------------------------------------------------
    def stamp(self) -> tuple:
        """Total-order stamp: (lamport, owner).

        Two managers can produce the SAME lamport for concurrent events;
        the unique owner id breaks every such tie identically, so all
        managers order those events the same way."""
        with self._lock:
            return (self._value, self.owner)

    def __repr__(self):
        return f"LamportClock({self.owner}={self._value})"


# -------------------------------------------------------------
# ADDITION 3: total-order helpers - OUTSIDE the class on purpose.
# Any code calls them directly, e.g. M4's zombie check:
#   if happens_before(result_stamp, requeue_stamp): drop the result
# (Inside a class they would turn into "methods" and break.)
# -------------------------------------------------------------
def order_key(lamport: int, node_id: str) -> tuple:
    """Package (number, name) into the pair every manager compares."""
    return (lamport, node_id)


def happens_before(a: tuple, b: tuple) -> bool:
    """True if stamp `a` strictly happened before stamp `b`.
    Equal numbers are broken by the unique name - the same rule on
    every manager, so everyone agrees on one single order."""
    return a < b


# -------------------------------------------------------------
# ADDITION 4: HybridClock - a SEPARATE class (does NOT edit
# LamportClock). Stamps = (wall-time-in-ms, small counter):
# readable real time for humans, ordering that survives clock jumps.
# -------------------------------------------------------------
class HybridClock:
    """Thread-safe Hybrid Logical Clock: (wall_ms, logical) stamps.

    Wall component = human-readable, correlates notes to real time.
    Logical component = ordering within the same ms, absorbs wall jumps
    (the stamp never goes backward, even if the wall clock does).
    wall= is injectable for tests (same pattern as LeaseTable(clock=...))."""

    def __init__(self, owner="", wall=None):
        self.owner = owner
        self._wall = wall if wall is not None else (lambda: int(time.time() * 1000))
        self._phys = 0      # last seen wall time in ms - never decreases
        self._logical = 0   # counter for events inside the same ms
        self._lock = threading.Lock()

    def send(self) -> tuple:
        """Local or outgoing event: advance and return the stamp."""
        with self._lock:
            p = self._wall()
            if p > self._phys:               # wall moved forward normally
                self._phys, self._logical = p, 0
            else:                            # same ms, or wall jumped backward
                self._logical += 1
            return (self._phys, self._logical)

    def recv(self, remote: tuple) -> tuple:
        """Merge a remote stamp (phys, logical) and advance."""
        with self._lock:
            rp, rl = remote
            m = max(self._phys, rp, self._wall())
            if m == self._phys == rp:        # tie on both sides: bump counter
                self._logical = max(self._logical, rl) + 1
            elif m == self._phys:            # ours is furthest along
                self._logical += 1
            elif m == rp:                    # theirs is furthest along
                self._logical = rl + 1
            else:
                self._logical = 0            # wall is ahead of both: fresh
            self._phys = m
            return (self._phys, self._logical)

    @property
    def value(self) -> tuple:
        """Read WITHOUT advancing."""
        with self._lock:
            return (self._phys, self._logical)

    @staticmethod
    def to_str(stamp: tuple) -> str:
        """Text form for notebook notes, e.g. "1733380925123.4"."""
        return f"{stamp[0]}.{stamp[1]}"

    @staticmethod
    def from_str(text: str) -> tuple:
        phys, logical = text.split(".")
        return (int(phys), int(logical))

    def __repr__(self):
        return f"HybridClock({self.owner}={self.to_str(self.value)})"


# -------------------------------------------------------------
# ADDITION 5: one doorway to each clock + the skew checker.
# Leases/heartbeats keep their monotonic (stopwatch) deadlines -
# these helpers just centralize who reads which clock, and the
# watchdog turns silent clock shifting into a visible WARNING.
# -------------------------------------------------------------
def mono_now() -> float:
    """Deadline timer: cannot jump when NTP/skew shifts the wall clock."""
    return time.monotonic()


# -------------------------------------------------------------
# ADDITION 7: the clock control file - how faults/skew_clock.sh
# shifts the wall watch WITHOUT any special permissions.
#
# Instead of moving the factory's master clock (needs the building
# manager's blessing), we stick a note on the wall-watch reader:
# "add N seconds to everything you read". From the farm's point of
# view the wall watch IS wrong, the stopwatch is not - exactly the
# situation the SkewWatchdog exists to catch.
# -------------------------------------------------------------
def _read_offset_s(path: str) -> float:
    """Read the control file; return the seconds to ADD to every wall
    reading. Missing file, empty file, or garbage -> 0.0 (a demo helper
    must never crash the farm)."""
    try:
        with open(path) as f:
            text = f.read().strip()
        return float(text) if text else 0.0
    except (OSError, ValueError):
        return 0.0


def wall_now() -> float:
    """Display timer: dashboard last_seen, log timestamps.

    If the clock control file (config.CLOCK_CONTROL_FILE) contains a
    number, that many seconds are ADDED to the reading, so the node
    behaves exactly as if its wall watch had been shifted. Writing the
    file is all faults/skew_clock.sh does - a plain `echo`, no
    SYS_TIME capability needed. Empty path = feature off."""
    path = config.CLOCK_CONTROL_FILE
    if path:
        return time.time() + _read_offset_s(path)
    return time.time()


class SkewWatchdog:
    """Detects wall-clock drift against the monotonic stopwatch.

    Baseline (wall - mono) is taken at startup. If the gap grows beyond
    max_drift_s, the wall clock was shifted or auto-corrected. Leases are
    unaffected (their deadlines use the stopwatch) - this makes the drift
    visible for the faults/skew_clock.sh demo."""

    def __init__(self, max_drift_s=2.0, wall=None, mono=None):
        self._wall = wall if wall is not None else wall_now
        self._mono = mono if mono is not None else mono_now
        self._baseline = self._wall() - self._mono()
        self.max_drift_s = max_drift_s
        self._stop = None       # background-runner controls (ADDITION 6)
        self._thread = None

    def check(self) -> float:
        """Return current drift in seconds; WARNING past the threshold."""
        drift = (self._wall() - self._mono()) - self._baseline
        if abs(drift) > self.max_drift_s:
            log.warning("clock skew detected: wall drifted %.2fs vs "
                        "monotonic (leases unaffected)", drift)
        return drift

    # ---------------------------------------------------------
    # ADDITION 6: let the watchdog run ITSELF in the background,
    # so nobody has to remember to call check() in a loop.
    # start() spawns a small helper thread that calls check()
    # every few seconds; stop() asks it to finish. The thread is
    # a daemon, so it never blocks Ctrl+C / shutdown.
    # ---------------------------------------------------------
    def start(self, every_s: float = 5.0) -> threading.Thread:
        """Check for skew every `every_s` seconds, in the background.

        The FIRST check happens after `every_s` (not instantly): the
        baseline was taken just now, so an instant check would always
        report ~0 drift. Returns the thread (so tests can join it)."""
        if self._thread is not None and self._thread.is_alive():
            return self._thread              # already running
        self._stop = threading.Event()

        def _loop():
            while not self._stop.wait(every_s):
                self.check()

        self._thread = threading.Thread(
            target=_loop, name="skew-watchdog", daemon=True
        )
        self._thread.start()
        return self._thread

    def stop(self):
        """Ask the background thread to stop after its current wait."""
        if self._stop is not None:
            self._stop.set()
        self._thread = None
