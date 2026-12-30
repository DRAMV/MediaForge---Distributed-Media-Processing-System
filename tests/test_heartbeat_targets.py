# FARM_HEARTBEAT_TARGETS decides which managers a worker sends its heartbeats to.
# config is read once at import, so each case starts a fresh interpreter with its own environment.
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def targets(**env):
    full = {k: v for k, v in os.environ.items() if not k.startswith("FARM_")}
    full.update(env)
    out = subprocess.run(
        [sys.executable, "-c",
         "from common import config; print('|'.join(config.HEARTBEAT_TARGETS))"],
        env=full, cwd=ROOT, capture_output=True, text=True, check=True,
    )
    return out.stdout.strip().split("|")


def test_default_is_the_single_manager_address():
    assert targets() == ["localhost:50051"]


def test_falls_back_to_farm_manager_address():
    assert targets(FARM_MANAGER_ADDRESS="manager:50051") == ["manager:50051"]


def test_comma_separated_list_is_split_and_trimmed():
    got = targets(FARM_HEARTBEAT_TARGETS="manager-1:50051, manager-2:50051 ,manager-3:50051")
    assert got == ["manager-1:50051", "manager-2:50051", "manager-3:50051"]


def test_empty_value_falls_back_instead_of_sending_nowhere():
    assert targets(FARM_HEARTBEAT_TARGETS="", FARM_MANAGER_ADDRESS="manager:50051") == ["manager:50051"]