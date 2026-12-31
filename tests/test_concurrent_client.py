import pathlib
import tempfile

from client import concurrent_client
from protos import farm_pb2


def test_parse_versions_valid_and_invalid():
    assert concurrent_client.parse_versions("", 3) == [1, 2, 3]
    assert concurrent_client.parse_versions("1, 3, 2", 3) == [1, 3, 2]
    for bad in ("0", "-1", "abc", "1,0", " , "):
        try:
            concurrent_client.parse_versions(bad, 2)
            raise AssertionError(f"expected ValueError for {bad!r}")
        except ValueError:
            pass
    print("PASS parse_versions validates integer versions >= 1")


def test_parse_args_same_video_and_validation():
    args = concurrent_client.parse_args(["video.mp4", "--same-video", "-n", "3"])
    assert args.same_video is True
    assert args.count == 3
    assert args.version_list == [1, 2, 3]

    args_custom = concurrent_client.parse_args(
        ["video.mp4", "--same-video", "--versions", "2,2,5", "--video-name", "promo.mp4"]
    )
    assert args_custom.count == 3
    assert args_custom.version_list == [2, 2, 5]
    assert args_custom.video_name == "promo.mp4"

    # --versions without --same-video must fail
    for bad_argv in (
        ["video.mp4", "--versions", "1,2"],
        ["video.mp4", "--same-video", "-n", "2", "--versions", "1,2,3"],
        ["video.mp4", "-n", "9"],
    ):
        try:
            concurrent_client.parse_args(bad_argv)
            raise AssertionError(f"expected SystemExit for {bad_argv}")
        except SystemExit:
            pass
    print("PASS parse_args validates --same-video, --versions, and safe count limit")


def test_m1_order_key_and_deterministic_winner():
    results = [
        {"index": 1, "accepted": True, "version": 1, "lamport": 10, "client_id": "client-9"},
        {"index": 2, "accepted": True, "version": 2, "lamport": 4, "client_id": "client-1"},
        {"index": 3, "accepted": True, "version": 2, "lamport": 4, "client_id": "client-2"},
        {"index": 4, "accepted": False, "version": 5, "lamport": 99, "client_id": "client-z"},
    ]
    winner = concurrent_client.pick_deterministic_winner(results)
    assert winner is results[2]

    # Higher Lamport breaks same-version tie even if client_id is lexicographically smaller
    tie = [
        {"index": 1, "accepted": True, "version": 2, "lamport": 5, "client_id": "client-a"},
        {"index": 2, "accepted": True, "version": 2, "lamport": 4, "client_id": "client-z"},
    ]
    assert concurrent_client.pick_deterministic_winner(tie) is tie[0]
    assert concurrent_client.pick_deterministic_winner([{"accepted": False}]) is None
    print("PASS M1 total-order key picks deterministic winner across version/lamport/client_id")


def test_classify_same_video_outcomes():
    results = [
        {"index": 1, "accepted": True, "outcome": "OK", "version": 1, "lamport": 1, "client_id": "c-1"},
        {"index": 2, "accepted": True, "outcome": "OK", "version": 2, "lamport": 1, "client_id": "c-2"},
        {"index": 3, "accepted": False, "outcome": "LOSER", "version": 1, "lamport": 2, "client_id": "c-3"},
        {"index": 4, "accepted": False, "outcome": "SKIPPED", "version": 2, "lamport": 2, "client_id": "c-4"},
        {"index": 5, "accepted": False, "outcome": "ERROR", "version": 3, "lamport": 3, "client_id": "c-5"},
    ]
    winner = concurrent_client.classify_same_video_outcomes(results)
    assert winner is results[1]
    assert [r["outcome"] for r in results] == ["SUPERSEDED", "WINNER", "LOSER", "SKIPPED", "ERROR"]
    print("PASS classify_same_video_outcomes assigns WINNER/SUPERSEDED/LOSER/SKIPPED/ERROR")


def test_upload_one_versioned_winner_loser_and_duplicate():
    seen_requests = []

    class FakeStub:
        def UploadVideo(self, request, timeout=None):
            seen_requests.append(request)
            if request.version == 2:
                return farm_pb2.UploadReply(
                    job_id="J-win",
                    data=b"video-bytes",
                    detail="transcode ok",
                    task_type="transcode",
                    won=True,
                    verdict="accepted v2 (beats stored v1)",
                )
            if request.version == 1:
                return farm_pb2.UploadReply(
                    job_id="-",
                    data=b"",
                    detail="stale: v2 already accepted",
                    task_type="transcode",
                    won=False,
                    verdict="stale: v2 already accepted",
                )
            return farm_pb2.UploadReply(
                job_id="-",
                data=b"",
                detail="duplicate input: identical file already processed",
                task_type="transcode",
                won=True,
            )

    req_ok, reply_ok = concurrent_client.proto_supports_versions()
    assert req_ok is True and reply_ok is True

    with tempfile.TemporaryDirectory(prefix="mediaforge-client-") as tmp:
        out_dir = pathlib.Path(tmp)
        stub = FakeStub()

        r_win = concurrent_client.upload_one(
            1, stub, "promo.mp4", b"raw", "transcode", 10.0, out_dir, version=2, client_id="c-2"
        )
        assert r_win["accepted"] is True
        assert r_win["ok"] is True
        assert r_win["bytes"] == len(b"video-bytes")
        assert (out_dir / "J-win_promo.mp4").read_bytes() == b"video-bytes"

        r_lose = concurrent_client.upload_one(
            2, stub, "promo.mp4", b"raw", "transcode", 10.0, out_dir, version=1, client_id="c-1"
        )
        assert r_lose["accepted"] is False
        assert r_lose["outcome"] == "LOSER"

        r_dup = concurrent_client.upload_one(
            3, stub, "promo.mp4", b"raw", "transcode", 10.0, out_dir, version=3, client_id="c-3"
        )
        assert r_dup["accepted"] is False
        assert r_dup["outcome"] == "SKIPPED"

        assert [(req.version, req.client_id) for req in seen_requests] == [
            (2, "c-2"),
            (1, "c-1"),
            (3, "c-3"),
        ]
    print("PASS upload_one handles versioned winner, referee loser, and dedup hit")


if __name__ == "__main__":
    test_parse_versions_valid_and_invalid()
    test_parse_args_same_video_and_validation()
    test_m1_order_key_and_deterministic_winner()
    test_classify_same_video_outcomes()
    test_upload_one_versioned_winner_loser_and_duplicate()
    print("PASS all concurrent_client tests")
