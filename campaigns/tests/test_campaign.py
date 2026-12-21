"""Tests for campaign.py: the plan's order, what submit passes and records, and the comparison
job.

A fake ``sbatch`` on PATH prints job ids, so nothing reaches Slurm. campaign.py imports AEH, so
run them where AEH is installed: the cluster venv, or locally
``uv run --project ../adaptive-execution-harness python -m pytest campaigns/tests``.
"""

from __future__ import annotations

import json
import os
import stat
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import campaign  # noqa: E402

SPEC = Path(__file__).resolve().parents[2] / "campaigns" / "specs" / "pilot-overhead.json"


def test_the_pilot_alternates_on_and_off() -> None:
    runs = campaign.plan(campaign.load_spec(SPEC))
    assert len(runs) == 10
    # ABBA: the order within a pair alternates, so a drift over the night cancels out.
    assert [r["observe"] for r in runs[:6]] == [True, False, False, True, True, False]
    assert [r["rep"] for r in runs[:4]] == [1, 1, 2, 2]


def test_a_missing_field_is_refused(tmp_path: Path) -> None:
    spec = tmp_path / "bad.json"
    spec.write_text(json.dumps({"name": "x", "configurations": {}, "params": "nope.json"}))
    with pytest.raises(SystemExit, match="repetitions"):
        campaign.load_spec(spec)


def test_submit_records_each_job_and_limits_parallel_jobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = tmp_path / "calls.txt"
    fake = tmp_path / "bin" / "sbatch"
    fake.parent.mkdir()
    fake.write_text(  # records the results root it was given, then its arguments
        f'#!/bin/sh\necho "$CAGEFLOW_RESULTS_ROOT $CAGEFLOW_OBSERVE $AEH_RUN_OF $@" >> {calls}\n'
        f"echo $((50000 + $(wc -l < {calls})))\n"
    )
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{fake.parent}{os.pathsep}{os.environ['PATH']}")

    spec = {**campaign.load_spec(SPEC), "max_parallel": 2}  # the spec says 1; test the lanes
    jobs = campaign.submit(spec, campaign.plan(spec), tmp_path / "out")
    assert jobs == [str(50001 + i) for i in range(10)]

    rows = json.loads((tmp_path / "out" / "campaign.json").read_text())["runs"]
    assert [r["job"] for r in rows] == [str(50001 + i) for i in range(10)]
    assert rows[0]["results"] == str(tmp_path / "out" / "runs" / "50001_r0")  # nested
    assert "--export" not in calls.read_text()  # an --export flag makes Dragon hang
    lines = calls.read_text().splitlines()
    assert all(line.split()[0] == str(tmp_path / "out" / "runs") for line in lines)
    assert [line.split()[1] for line in lines[:4]] == ["1", "0", "0", "1"]  # on, off; off, on (ABBA)
    assert all(line.split()[-1].endswith("config/config.json") for line in lines)  # no copies
    assert [line.split()[2] for line in lines[:3]] == ["1/10", "2/10", "3/10"]  # run i/N
    names = [line.split()[5] for line in lines]
    assert names[:4] == ["pilot-overhead-0", "pilot-overhead-1"] * 2  # two lanes, so 2 at once


def test_the_comparison_job_waits_for_every_run_on_a_cpu(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = tmp_path / "calls.txt"
    fake = tmp_path / "bin" / "sbatch"
    fake.parent.mkdir()
    fake.write_text(f'#!/bin/sh\necho "$@" >> {calls}\necho 60000\n')
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{fake.parent}{os.pathsep}{os.environ['PATH']}")

    spec = {**campaign.load_spec(SPEC), "name": "pilot-overhead-abc123"}
    job = campaign.submit_comparison(spec, ["50001", "50002"], tmp_path / "out")

    call = calls.read_text()
    assert job == "60000"
    assert "--dependency=afterany:50001:50002" in call and "-p cpu" in call
    assert "--export" not in call and "--gres" not in call  # no GPU, no exported variables
    assert f"{sys.executable} -m aeh.observe.reports.campaign" in call


def test_a_time_limit_reaches_every_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = tmp_path / "calls.txt"
    fake = tmp_path / "bin" / "sbatch"
    fake.parent.mkdir()
    fake.write_text(f'#!/bin/sh\necho "$@" >> {calls}\necho 70000\n')
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{fake.parent}{os.pathsep}{os.environ['PATH']}")
    spec = {**campaign.load_spec(SPEC), "time_limit": "01:00:00"}
    campaign.submit(spec, campaign.plan(spec), tmp_path / "out")
    assert all(" -t 01:00:00 " in f" {line} " for line in calls.read_text().splitlines())
