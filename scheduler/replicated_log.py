import threading


class ReplicatedLog:
    """The list of accepted jobs that every manager keeps a copy of.

    Entries are numbered 1, 2, 3 ... Each entry remembers the term
    (election round) in which the leader wrote it.
    """

    def __init__(self, node_id, total_nodes):
        if total_nodes < 1:
            raise ValueError("total_nodes must be at least 1")
        self.node_id = node_id
        self.total_nodes = total_nodes
        self.entries = []          # [{"term": 1, "command": {...}}, ...]
        self.commit_index = 0      # entries 1..commit_index are safe
        self._acks = {}            # entry number -> set of node ids that have it
        self._acks_term = None
        self._lock = threading.RLock()

    def _majority(self):
        return self.total_nodes // 2 + 1

    def last_index(self):
        with self._lock:
            return len(self.entries)

    def term_at(self, index):
        """Term of entry number `index`. 0 if there is no such entry."""
        with self._lock:
            if index < 1 or index > len(self.entries):
                return 0
            return self.entries[index - 1]["term"]

    # ---- leader side -----------------------------------------------------
    def append(self, term, command):
        """Leader writes a new entry. Returns its number."""
        with self._lock:
            self._forget_acks_from_older_terms(term)
            self.entries.append({"term": term, "command": command})
            index = len(self.entries)
            self._acks[index] = {self.node_id}      # the leader has it
            self._advance_commit(term )
            return index

    def record_ack(self, index, node_id, current_term=None):
        """A follower says it has entries up to `index`.

        `current_term` is the leader's term. If it is not given, we use the
        term of the newest entry in the leader's own log.
        """
        with self._lock:
            if current_term is None:
                current_term = self.term_at(len(self.entries))
            self._forget_acks_from_older_terms(current_term)
            for i in range(self.commit_index + 1, min(index, len(self.entries)) + 1):
                self._acks.setdefault(i, set()).update((self.node_id, node_id))
            self._advance_commit(current_term)
            return self.commit_index >= index

    def entries_from(self, index):
        """What to send a follower that already has entries 1..index-1."""
        with self._lock:
            if index < 1:
                index = 1
            return list(self.entries[index - 1:])
        
    def _forget_acks_from_older_terms(self, term):
        """Acks counted under an older leader must not count for this one."""
        if self._acks_term != term:
            self._acks = {}
            self._acks_term = term
        

    def _advance_commit(self, current_term):
        """Move commit_index forward as far as it is safe.
        
        Only an entry written in the leader's CURRENT term is commited by counting copies.
        Older entries become committed together with it.
        """
        new_commit = self.commit_index
        for number in range(self.commit_index + 1, len(self.entries) + 1):
            copies = len(self._acks.get(number, ()))
            if copies < self._majority():
                break
            if self.term_at(number) == current_term:
                new_commit = number
        self.commit_index = new_commit

    # ---- follower side ---------------------------------------------------
    def accept(self, prev_index, prev_term, entries):
        """Follower: add entries after prev_index. False = I'm missing some."""
        with self._lock:
            if prev_index < 0:
                return False
            if prev_index > len(self.entries):
                return False
            if prev_index >= 1 and self.term_at(prev_index) != prev_term:
                return False
            for offset, entry in enumerate(entries):
                position = prev_index + offset          # 0-based slot
                if position < len(self.entries):
                    if self.entries[position]["term"] == entry["term"]:
                        continue                         # already have it
                    if position < self.commit_index:
                        return False
                    self.entries = self.entries[:position]   # conflict: cut here
                self.entries.append(entry)
            return True

    def commit_to(self, index):
        """Follower: the leader says entries up to `index` are safe."""
        with self._lock:
            self.commit_index = max(self.commit_index, min(index, len(self.entries)))

    def committed(self):
        with self._lock:
            return self.entries[:self.commit_index]