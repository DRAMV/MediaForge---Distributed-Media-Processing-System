import time
from concurrent import futures

import grpc

from protos import farm_pb2_grpc
from scheduler.election import ElectionNode, LEADER
from scheduler.node import GrpcTransport, RaftService
from scheduler.replicated_log import ReplicatedLog

ADDRESSES = ["localhost:50071", "localhost:50072", "localhost:50073"]

FIVE_ADDRESSES = ["localhost:50081", "localhost:50082", "localhost:50083", "localhost:50084", "localhost:50085"]


def start_manager(address, log=None, addresses=ADDRESSES):
    if log is None:
        log = ReplicatedLog(address, len(addresses))

    peers = [
        a for a in addresses
        if a != address
    ]

    node = ElectionNode(
        address,
        peers,
        GrpcTransport(log=log),
        timeout_range=(0.3, 0.6),
        heartbeat_every=0.1,
        log_info=lambda: (
            log.last_index(),
            log.term_at(log.last_index())
        )
    )

    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=4)
    )

    farm_pb2_grpc.add_RaftServicer_to_server(
        RaftService(node, log),
        server
    )

    server.add_insecure_port(address)
    server.start()
    node.start()

    return {
        "node": node,
        "server": server,
        "log": log
    }


def stop(m):
    m["node"].stop()
    m["server"].stop(0).wait(timeout=2)


def wait_until(check, seconds=5):
    end = time.time() + seconds
    while time.time() < end:
        if check():
            return True
        time.sleep(0.05)
    return False


def find_leader(managers):
    assert wait_until(lambda: any(
        m["node"].state == LEADER for m in managers.values()))
    return next(a for a, m in managers.items() if m["node"].state == LEADER)


def test_job_reaches_all_managers_and_commits():
    managers = {a: start_manager(a) for a in ADDRESSES}
    leader = managers[find_leader(managers)]
    index = leader["log"].append(leader["node"].term, {"op": "ENQUEUE_JOB", "job_id": "J-1"})
    assert wait_until(lambda: leader["log"].commit_index >= index)
    print("PASS leader commits after a majority has the entry")
    assert wait_until(lambda: all(
        m["log"].commit_index == 1 and m["log"].last_index() == 1
        for m in managers.values()))
    print("PASS every manager has the entry and knows it is committed")
    for m in managers.values():
        stop(m)


def test_commit_with_one_manager_down_and_catch_up():
    managers = {a: start_manager(a) for a in ADDRESSES}
    leader_addr = find_leader(managers)
    leader = managers[leader_addr]
    follower_addr = next(a for a in ADDRESSES if a != leader_addr)
    old_log = managers[follower_addr]["log"]
    stop(managers[follower_addr])                 # one follower goes down

    for n in (1, 2):
        index = leader["log"].append(leader["node"].term, {"op": "ENQUEUE_JOB", "job_id": f"J-{n}"})
    assert wait_until(lambda: leader["log"].commit_index >= index)
    print("PASS commits with 1 of 3 managers down")

    managers[follower_addr] = start_manager(follower_addr, log=old_log)   # it comes back
    assert wait_until(lambda: old_log.last_index() == 2 and old_log.commit_index == 2)
    print("PASS restarted manager catches up")
    for m in managers.values():
        stop(m)

def test_manager_with_an_old_log_cannot_win():
    managers = {a: start_manager(a) for a in ADDRESSES}
    leader_addr = find_leader(managers)
    leader = managers[leader_addr]
    others = [a for a in ADDRESSES if a != leader_addr]
    stale_addr, good_addr = others
    stale_log = managers[stale_addr]["log"]
    stop(managers[stale_addr])                         # this one misses the job

    index = leader["log"].append(leader["node"].term, {"op": "ENQUEUE_JOB", "job_id": "J-9"})
    assert wait_until(lambda: leader["log"].commit_index >= index)   # leader + good one

    stop(leader)                                       # leader dies
    managers[stale_addr] = start_manager(stale_addr, log=stale_log)  # stale one is back
    assert wait_until(lambda: managers[good_addr]["node"].state == LEADER, seconds=8)
    assert managers[stale_addr]["node"].state != LEADER
    assert managers[good_addr]["log"].last_index() == 1             # job is still there
    print("PASS manager with an old log cannot win; the committed job survives")
    for a in (stale_addr, good_addr):
        stop(managers[a])
        
def five_managers():
    return {
        address: start_manager(
            address,
            addresses=FIVE_ADDRESSES
        )
        for address in FIVE_ADDRESSES
    }


def test_five_managers_commit_with_two_down():
    managers = five_managers()

    try:
        leader_addr = find_leader(managers)
        leader = managers[leader_addr]

        others = [
            a for a in FIVE_ADDRESSES
            if a != leader_addr
        ]

        for address in others[:2]:
            stop(managers.pop(address))

        index = leader["log"].append(
            leader["node"].term,
            {
                "op": "ENQUEUE_JOB",
                "job_id": "J-1"
            }
        )

        assert wait_until(
            lambda: leader["log"].commit_index >= index
        )

        print("PASS commits with two of five managers down")

    finally:
        for manager in managers.values():
            stop(manager)


def test_five_managers_cannot_commit_with_three_down():
    managers = five_managers()

    try:
        leader_addr = find_leader(managers)
        leader = managers[leader_addr]

        others = [
            a for a in FIVE_ADDRESSES
            if a != leader_addr
        ]

        for address in others[:3]:
            stop(managers.pop(address))

        index = leader["log"].append(
            leader["node"].term,
            {
                "op": "ENQUEUE_JOB",
                "job_id": "J-1"
            }
        )

        assert not wait_until(
            lambda: leader["log"].commit_index >= index,
            seconds=1.5
        )

        assert leader["log"].commit_index < index

        print("PASS no commit with only two managers")

    finally:
        for manager in managers.values():
            stop(manager)


    def test_a_rejoining_manager_catches_up_in_a_five_manager_cluster():
        managers = five_managers()

        try:
            leader_addr = find_leader(managers)
            leader = managers[leader_addr]

            follower_addr = next(
                a for a in FIVE_ADDRESSES
                if a != leader_addr
            )

            old_log = managers[follower_addr]["log"]

            stop(managers.pop(follower_addr))

            for n in (1, 2, 3):
                index = leader["log"].append(
                    leader["node"].term,
                    {
                        "op": "ENQUEUE_JOB",
                        "job_id": f"J-{n}"
                    }
                )

            assert wait_until(
                lambda: leader["log"].commit_index >= index
            )

            managers[follower_addr] = start_manager(
                follower_addr,
                log=old_log,
                addresses=FIVE_ADDRESSES
            )

            assert wait_until(
                lambda: (
                    old_log.last_index() == index
                    and old_log.commit_index == index
                )
            )

            assert (
                old_log.entries_from(1)
                == leader["log"].entries_from(1)[:index]
            )

            print("PASS restarted manager catches up correctly")

        finally:
            for manager in managers.values():
                stop(manager)

if __name__ == "__main__":
    test_job_reaches_all_managers_and_commits()
    test_commit_with_one_manager_down_and_catch_up()
    test_manager_with_an_old_log_cannot_win()
    test_five_managers_commit_with_two_down()
    test_five_managers_cannot_commit_with_three_down()
    test_a_rejoining_manager_catches_up_in_a_five_manager_cluster()