from scheduler.replicated_log import ReplicatedLog


def test_commit_needs_majority():
    leader = ReplicatedLog("m1", total_nodes=3)
    i = leader.append(1, {"job": "J-1"})
    assert leader.commit_index == 0          # only the leader has it
    assert leader.record_ack(i, "m2") is True  # 2 of 3 = majority
    assert leader.commit_index == 1
    print("PASS commit needs majority")


def test_follower_copies_and_catches_up():
    leader = ReplicatedLog("m1", 3)
    follower = ReplicatedLog("m2", 3)
    for n in range(3):
        leader.append(1, {"job": f"J-{n}"})
    # follower is empty, so sending only entry 3 must be refused
    assert follower.accept(2, 1, leader.entries_from(3)) is False
    # leader backs up and sends everything
    assert follower.accept(0, 0, leader.entries_from(1)) is True
    assert follower.last_index() == 3
    print("PASS follower catches up")


def test_conflicting_entries_are_replaced():
    follower = ReplicatedLog("m2", 3)
    follower.accept(0, 0, [{"term": 1, "command": "old"}])
    new = [{"term": 2, "command": "new"}]
    assert follower.accept(0, 0, new) is True
    assert follower.entries == new
    print("PASS conflicts replaced")

def test_heartbeat_does_not_cut_the_log():
    follower = ReplicatedLog("m2", 3)
    follower.accept(0, 0, [{"term": 1, "command": "a"}, {"term": 1, "command": "b"}])
    assert follower.accept(1, 1, []) is True      # empty heartbeat
    assert follower.last_index() == 2
    print("PASS heartbeat keeps entries")


def test_follower_commit_is_capped():
    follower = ReplicatedLog("m2", 3)
    follower.accept(0, 0, [{"term": 1, "command": "a"}])
    follower.commit_to(5)
    assert follower.commit_index == 1
    print("PASS commit capped at last entry")
    
def test_log_needs_at_least_one_node():
    try:
        ReplicatedLog("m1", 0)
    except ValueError:
        print("PASS zero nodes refused")
        return
    raise AssertionError("expected ValueError")

def test_term_at_outside_the_log_is_zero():
    log = ReplicatedLog("m1", 3)
    log.append(1, {"job": "a"})
    assert log.term_at(0) == 0
    assert log.term_at(5) == 0
    assert log.term_at(1) == 1
    print("PASS term_at outside the log")
    
def test_entries_from_zero_or_negative_starts_at_the_beginning():
    log = ReplicatedLog("m1", 3)
    log.append(1, {"job": "a"})
    log.append(1, {"job": "b"})
    assert len(log.entries_from(0)) == 2
    assert len(log.entries_from(-3)) == 2
    assert len(log.entries_from(2)) == 1
    assert log.entries_from(10) == []
    print("PASS entries_from handles index below 1")
    
def test_negative_prev_index_is_refused():
    follower = ReplicatedLog("m2", 3)
    assert follower.accept(-1, 0, [{"term": 1, "command": "a"}]) is False
    assert follower.last_index() == 0
    print("PASS negative prev_index refused")
    
def test_follower_refuses_to_erase_a_committed_entry():
    follower = ReplicatedLog("m2", 3)
    follower.accept(0, 0, [{"term": 1, "command": "a"}])
    follower.commit_to(1)
    different = [{"term": 2, "command": "b"}]
    assert follower.accept(0, 0, different) is False
    assert follower.entries == [{"term": 1, "command": "a"}]
    print("PASS committed entry is never erased")
    
def test_acks_from_an_older_term_are_forgotten():
    log = ReplicatedLog("m1", total_nodes=5)
    first = log.append(1, {"job": "a"})
    log.record_ack(first, "m2", current_term=1)       # 2 of 5 have it
    second = log.append(2, {"job": "b"})               # leadership changed
    log.record_ack(second, "m3", current_term=2)       # m1 and m3 only
    assert log.commit_index == 0
    print("PASS old acks are not reused")
    
def test_old_term_entry_is_not_committed_by_counting_alone():
    log = ReplicatedLog("m1", total_nodes=3)
    log.append(1, {"job": "old"})                      # written in term 1
    log.record_ack(1, "m2", current_term=2)            # new leader in term 2
    assert log.commit_index == 0
    new_index = log.append(2, {"job": "new"})          # first entry of term 2
    log.record_ack(new_index, "m2", current_term=2)
    assert log.commit_index == 2
    print("PASS old term entry waits for a current term entry")

if __name__ == "__main__":
    test_commit_needs_majority()
    test_follower_copies_and_catches_up()
    test_conflicting_entries_are_replaced()
    test_heartbeat_does_not_cut_the_log()
    test_follower_commit_is_capped()
    test_log_needs_at_least_one_node()
    test_term_at_outside_the_log_is_zero()
    test_entries_from_zero_or_negative_starts_at_the_beginning()
    test_negative_prev_index_is_refused()
    test_follower_refuses_to_erase_a_committed_entry()
    test_acks_from_an_older_term_are_forgotten()
    test_old_term_entry_is_not_committed_by_counting_alone()