"""
M1: winner/loser verdicts for uploads of the SAME file name.

The story: two people upload two edits of "promo.mp4" - v1 and v2 -
from two machines, seconds apart. Without ordering, whichever bytes
arrive last quietly win, and the farm can end up processing the OLDER
edit while nobody notices. With versions + Lamport stamps the manager
keeps ONE record per file name and applies ONE total-order rule:

  1. higher version number wins
  2. same version number -> the bigger (lamport, client_id) stamp wins
     (the same tie-break used everywhere else in M1: clock.order_key)

The reply tells the uploader plainly: WINNER (accepted) or LOSER
(something already accepted beats yours - stale edit or lost tie).

Pure logic + one in-memory table: no queues, no storage, no gRPC.
Wiring lives in node.py (see the hand-off note); tests in
tests/test_versions.py.

NOTE for node.py's owner: call check() at the upload gate, and only
call accept() AFTER replication succeeded - so a failed upload never
consumes its own version slot (a retry with the same stamp must still
be able to win).
"""
from common.clock import happens_before


class VersionTable:
    """One record per file name: the (version, stamp, job_id) that won."""

    def __init__(self):
        self._accepted = {}   # filename -> (version, (lamport, client_id), job_id)

    def check(self, filename: str, version: int, stamp: tuple) -> tuple:
        """Decide an upload BEFORE any work starts.

        stamp  : (lamport, client_id) from the upload's total-order stamp
        returns: (won, reason) - reason is shown to the client verbatim.
        """
        current = self._accepted.get(filename)
        if current is None:
            return True, f"accepted v{version} (first upload of {filename})"

        cur_v, cur_stamp, _ = current
        if version > cur_v:
            return True, f"accepted v{version} (beats stored v{cur_v})"
        if version < cur_v:
            return False, (f"stale: v{cur_v} already accepted "
                           f"for {filename} - your v{version} was not applied")

        # Same version number: settle it with the total-order stamp.
        if happens_before(cur_stamp, stamp):
            return True, (f"accepted v{version} (stamp {stamp[0]}/{stamp[1]} "
                          f"beats stored {cur_stamp[0]}/{cur_stamp[1]})")
        return False, (f"lost the tie for {filename}: v{version} stamp "
                       f"{stamp[0]}/{stamp[1]} does not beat accepted "
                       f"{cur_stamp[0]}/{cur_stamp[1]}")

    def accept(self, filename: str, version: int, stamp: tuple, job_id: str = ""):
        """Store the winner. Call ONLY after the job is really committed."""
        self._accepted[filename] = (version, tuple(stamp), job_id)

    def accepted(self, filename: str):
        """Read back the current winner, or None. Handy for the dashboard."""
        record = self._accepted.get(filename)
        return None if record is None else {
            "version": record[0], "stamp": record[1], "job_id": record[2],
        }
