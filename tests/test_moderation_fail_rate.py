import os
import random
from types import SimpleNamespace

from worker.tasks import moderation


def _with_env(updates, fn):
    saved = {k: os.environ.get(k) for k in updates}
    try:
        for k, v in updates.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        return fn()
    finally:
        for k, old in saved.items():
            if old is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = old


def test_content_fail_rate_parsing_and_validation():
    assert _with_env({"FARM_CONTENT_FAIL_RATE": None}, moderation._content_fail_rate) == 0.0
    assert _with_env({"FARM_CONTENT_FAIL_RATE": ""}, moderation._content_fail_rate) == 0.0
    assert _with_env({"FARM_CONTENT_FAIL_RATE": "0.25"}, moderation._content_fail_rate) == 0.25
    assert _with_env({"FARM_CONTENT_FAIL_RATE": "1"}, moderation._content_fail_rate) == 1.0

    for bad in ("-0.1", "1.5", "nan", "inf", "abc"):
        try:
            _with_env({"FARM_CONTENT_FAIL_RATE": bad}, moderation._content_fail_rate)
            raise AssertionError(f"expected ValueError for {bad!r}")
        except ValueError:
            pass
    print("PASS FARM_CONTENT_FAIL_RATE parses valid values and rejects invalid ones")


def test_maybe_inject_content_failure_zero_and_one():
    job = SimpleNamespace(job_id="J-mod-1", filename="sample.mp4", data=b"")

    # Rate 0.0 is a no-op
    moderation._maybe_inject_content_failure(job, rate=0.0)

    # Rate 1.0 always raises RuntimeError with job_id and rate
    try:
        moderation._maybe_inject_content_failure(job, rate=1.0)
        raise AssertionError("expected RuntimeError when rate=1.0")
    except RuntimeError as exc:
        msg = str(exc)
        assert "J-mod-1" in msg
        assert "FARM_CONTENT_FAIL_RATE=1" in msg

    for bad_rate in (-0.5, 1.1, float("nan")):
        try:
            moderation._maybe_inject_content_failure(job, rate=bad_rate)
            raise AssertionError(f"expected ValueError for rate={bad_rate}")
        except ValueError:
            pass
    print("PASS _maybe_inject_content_failure handles 0.0, 1.0, and invalid rates")


def test_deterministic_seed_and_custom_rng():
    job = SimpleNamespace(job_id="J-seed", filename="sample.mp4", data=b"")

    def sample_sequence():
        outcomes = []
        for _ in range(10):
            try:
                moderation._maybe_inject_content_failure(job, rate=0.5)
                outcomes.append(False)
            except RuntimeError:
                outcomes.append(True)
        return outcomes

    # Reset cached RNG by alternating seeds
    _with_env({"FARM_CONTENT_FAIL_SEED": "999"}, moderation._get_fail_rng)
    seq1 = _with_env({"FARM_CONTENT_FAIL_SEED": "42"}, sample_sequence)
    _with_env({"FARM_CONTENT_FAIL_SEED": "999"}, moderation._get_fail_rng)
    seq2 = _with_env({"FARM_CONTENT_FAIL_SEED": "42"}, sample_sequence)
    assert seq1 == seq2
    assert any(seq1) and not all(seq1)

    # Custom rng overrides global env RNG
    rng = random.Random(7)
    first_roll = random.Random(7).random()
    triggered = False
    try:
        moderation._maybe_inject_content_failure(job, rate=first_roll + 0.01, rng=rng)
    except RuntimeError:
        triggered = True
    assert triggered is True
    print("PASS deterministic seed and custom RNG produce reproducible failures")


def test_run_triggers_injection_before_ffmpeg_or_model_load():
    job = SimpleNamespace(job_id="J-fast-fail", filename="sample.mp4", data=b"not-a-video")

    def call_run():
        try:
            moderation.run(job)
            raise AssertionError("expected simulated failure before FFmpeg/model load")
        except RuntimeError as exc:
            assert "Simulated moderation content failure" in str(exc)
            assert "J-fast-fail" in str(exc)

    _with_env({"FARM_CONTENT_FAIL_RATE": "1.0"}, call_run)
    print("PASS moderation.run triggers content failure injection before FFmpeg/model load")


if __name__ == "__main__":
    test_content_fail_rate_parsing_and_validation()
    test_maybe_inject_content_failure_zero_and_one()
    test_deterministic_seed_and_custom_rng()
    test_run_triggers_injection_before_ffmpeg_or_model_load()
    print("PASS all moderation_fail_rate tests")
