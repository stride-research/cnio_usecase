"""Submit a campaign: one parameter file, run several times (per configuration and observe value),
one Slurm job each, at most ``max_parallel`` running at once.

Usage, on the cluster's login node (it calls sbatch), from ~/software/cnio_usecase, with the
pipeline's venv python (AEH builds the comparison and posts to Discord)::
    PY=~/.venvs/cnio_usecase_v3/bin/python
    $PY campaigns/campaign.py campaigns/specs/pilot-overhead.json

Each campaign gets a fresh name, the spec's plus six hex characters (``pilot-overhead-3f9a1c``),
so resubmitting a spec never collides with an earlier campaign.

It submits every run, then one small comparison job that Slurm starts only after every run has
ended; that job writes the comparison and posts it to Discord. A campaign embed is posted at
submission. The script returns right away: nothing waits on the login node.

A spec::

    {
      "name": "pilot-overhead",
      "configurations": {"S": "pipeline/scripts/run_sbatch.sh",
                         "A": "pipeline/scripts/run_sbatch.sh"},
      "params": "pipeline/config/config.json",
      "repetitions": 5,
      "observe": [true, false],
      "max_parallel": 2
    }

Two words, two things: a **configuration** is S, A, H, D or G (the proposal's term), mapped to the
script that launches it; **params** is the pipeline's parameter file (CageFlow's JSON config).
Each run gets its letter as ``CAGEFLOW_CONFIGURATION`` (the pipeline runs S or A from it and
writes it to the run's manifest), so S and A can share one script.

``observe``, ``max_parallel`` and ``time_limit`` are optional (default ``[true]``, 1, and
run_sbatch.sh's own limit); ``time_limit`` is each run's Slurm limit, e.g. ``"01:00:00"``. One parameter file per
campaign for now; ``plan`` already loops over a list of them, so several input cases later means
accepting a list in ``params``.

Everything a campaign makes lives in ``campaigns/<name>/``: ``campaign.json`` (one row per run),
``logs/`` (each job's stdout and stderr), ``runs/<job>_r0``
(each run's results, through run_sbatch.sh's ``CAGEFLOW_RESULTS_ROOT``), and
``comparison.html``/``.json`` (``python -m aeh.observe.reports.campaign``).

How the limit works: job i is named ``<name>-<i % max_parallel>`` and submitted with
``--dependency=singleton``, and Slurm runs at most one job per name at a time.

It imports AEH (for the Discord post), so it runs with the pipeline's venv python, and the
comparison job runs with the same one.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

from aeh.observe.notify import discord

ROOT = Path(__file__).resolve().parent.parent  # the cnio_usecase checkout
LOGOS = [ROOT / "assets" / "ie_university.png", ROOT / "assets" / "cnio-stop-cancer.png"]


def load_spec(path: Path) -> dict:
    """Read a campaign spec and fill in the optional fields.

    Args:
        path: The spec's JSON file.

    Returns:
        The spec, with ``observe`` and ``max_parallel`` set.

    Raises:
        SystemExit: If a required field is missing, or a script or parameter file does not exist.
    """
    spec = json.loads(path.read_text())
    missing = {"name", "configurations", "params", "repetitions"} - spec.keys()
    if missing:
        raise SystemExit(f"{path}: missing {sorted(missing)}")
    spec.setdefault("observe", [True])
    spec.setdefault("max_parallel", 1)
    spec.setdefault("time_limit", None)  # e.g. "01:00:00"; None keeps run_sbatch.sh's own limit
    for rel in [*spec["configurations"].values(), spec["params"]]:
        if not (ROOT / rel).is_file():
            raise SystemExit(f"{path}: {rel} does not exist under {ROOT}")
    return spec


def plan(spec: dict) -> list[dict]:
    """Every run of the campaign, in submission order.

    Runs that will be compared (the configurations and observe values of one repetition) are
    adjacent, so they run close together in time. Their order alternates from one repetition to
    the next (rep 1 on then off, rep 2 off then on, ...), so a drift over the campaign (caches
    warming, node load, the MSA server slowing) cancels out instead of biasing every pair the same
    way (an ABBA design).

    Args:
        spec: A spec from ``load_spec``.

    Returns:
        One dict per run: configuration, script, params, observe, rep.
    """
    runs = []
    param_files = [spec["params"]]  # one input case today; a list here later
    for rep, params in itertools.product(range(1, spec["repetitions"] + 1), param_files):
        observe_order = spec["observe"] if rep % 2 else list(reversed(spec["observe"]))
        for letter, observe in itertools.product(spec["configurations"], observe_order):
            runs.append(
                {
                    "configuration": letter,
                    "script": spec["configurations"][letter],
                    "params": params,
                    "observe": observe,
                    "rep": rep,
                }
            )
    return runs


def submit(spec: dict, runs: list[dict], out: Path) -> list[str]:
    """Submit each run and append its row to ``out/campaign.json`` as soon as it is queued.

    Args:
        spec: The spec.
        runs: The rows from ``plan``.
        out: The campaign's directory.

    Returns:
        The job ids, in submission order.

    Raises:
        SystemExit: If sbatch fails; the rows submitted so far stay in campaign.json.
    """
    rows: list[dict] = []
    (out / "logs").mkdir(parents=True, exist_ok=True)
    runs_dir = out / "runs"  # each job writes runs/<job>_r0 (run_sbatch.sh's CAGEFLOW_RESULTS_ROOT)
    for i, run in enumerate(runs):
        script = ROOT / run["script"]
        track = script.parent.parent  # run_sbatch.sh uses its working directory as the track
        cmd = [
            "sbatch", "--parsable",
            "-J", f"{spec['name']}-{i % spec['max_parallel']}",
            "--dependency=singleton",
            *(["-t", spec["time_limit"]] if spec["time_limit"] else []),
            "-o", str(out / "logs" / "%j.out"),
            "-e", str(out / "logs" / "%j.err"),
            str(script), str(ROOT / run["params"]),
        ]
        # The results root goes in sbatch's own environment, which Slurm passes to the job by
        # default. Never as --export=...: that sets SLURM_EXPORT_ENV inside the job, and Dragon's
        # processes then fail to attach to its runtime and the run hangs (jobs 45394, 45405, 45425).
        env = {
            **os.environ,
            "CAGEFLOW_RESULTS_ROOT": str(runs_dir),
            "CAGEFLOW_OBSERVE": "1" if run["observe"] else "0",  # main.py records it per run
            "CAGEFLOW_CONFIGURATION": run["configuration"],  # S or A: main.py runs it, manifest says
            # AEH leads the run's Discord messages with [<campaign> · run i/N · p %].
            "AEH_CAMPAIGN": spec["name"],
            "AEH_RUN_OF": f"{i + 1}/{len(runs)}",
        }
        done = subprocess.run(cmd, cwd=track, env=env, capture_output=True, text=True, check=False)
        if done.returncode != 0:
            raise SystemExit(f"sbatch failed on run {i + 1}: {done.stderr.strip()}")
        job = done.stdout.strip().split(";")[0]
        rows.append({**run, "job": job, "results": str(runs_dir / f"{job}_r0")})
        (out / "campaign.json").write_text(json.dumps({"spec": spec, "runs": rows}, indent=2))
        print(f"{job}  {run['configuration']}  {run['params']}  observe={run['observe']}  "
              f"rep {run['rep']}")
    return [r["job"] for r in rows]


def submit_comparison(spec: dict, jobs: list[str], out: Path) -> str:
    """Queue the campaign's last job: build the comparison and post it, once every run has ended.

    A one-CPU job on the cpu partition (no GPU, so it preempts no one), started by Slurm only
    after all of ``jobs`` end, however each one ended (``afterany``). Nothing waits on the login
    node meanwhile. It runs the same python as this script, the pipeline's venv, where AEH is.

    Args:
        spec: The spec, with the campaign's final name.
        jobs: The runs' job ids.
        out: The campaign's directory.

    Returns:
        The comparison job's id.

    Raises:
        SystemExit: If sbatch fails.
    """
    env_file = os.environ.get("FLOWGENTIC_ENV_FILE") or str(ROOT / ".env")
    compare = (
        f"{sys.executable} -m aeh.observe.reports.campaign {out / 'campaign.json'} "
        f"--discord --env-file {env_file} "
        + " ".join(f"--logo {logo}" for logo in LOGOS)
    )
    cmd = [
        "sbatch", "--parsable",
        "-p", "cpu", "-c", "1", "--mem=2G", "-t", "00:15:00",
        "-J", f"{spec['name']}-compare",
        f"--dependency=afterany:{':'.join(jobs)}",
        "-o", str(out / "logs" / "compare-%j.out"),
        "-e", str(out / "logs" / "compare-%j.err"),
        "--wrap", compare,
    ]
    done = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise SystemExit(f"sbatch failed on the comparison job: {done.stderr.strip()}")
    return done.stdout.strip().split(";")[0]


def main() -> None:
    """Parse the command line, plan the campaign, and submit it."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("spec", type=Path)
    args = parser.parse_args()
    spec = load_spec(args.spec)
    spec["name"] = f"{spec['name']}-{uuid.uuid4().hex[:6]}"  # never taken
    out = ROOT / "campaigns" / spec["name"]
    runs = plan(spec)
    print(f"{spec['name']}: {len(runs)} runs, at most {spec['max_parallel']} at once")
    jobs = submit(spec, runs, out)
    compare = submit_comparison(spec, jobs, out)
    print(f"{compare}  comparison (cpu partition, after every run ends)")
    discord.load_env_file(os.environ.get("FLOWGENTIC_ENV_FILE") or ROOT / ".env")
    discord.campaign(f"{spec['name']} submitted", f"{len(jobs)} runs (jobs {jobs[0]} to "
                     f"{jobs[-1]})")


if __name__ == "__main__":
    main()
