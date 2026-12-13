"""Submit a campaign: one parameter file, run several times (per configuration and observe value),
one Slurm job each, at most ``max_parallel`` running at once.

Usage, on the cluster's login node (it calls sbatch), from ~/software/cnio_usecase, with the
pipeline's venv python (AEH builds the comparison and posts to Discord)::
    PY=~/.venvs/cnio_usecase/bin/python
    $PY e2e/campaign.py campaigns/specs/pilot-overhead.json            # submit
    $PY e2e/campaign.py campaigns/specs/pilot-overhead.json --dry-run  # print, submit nothing

Each campaign gets a fresh name, the spec's plus six hex characters (``pilot-overhead-3f9a1c``),
so resubmitting a spec never collides with an earlier campaign.

It submits every run, then one small comparison job that Slurm starts only after every run has
ended; that job writes the comparison and posts it to Discord. A campaign embed is posted at
submission. The script returns right away: nothing waits on the login node.

A spec::

    {
      "name": "pilot-overhead",
      "configurations": {"S": "e2e/1_sync/adapted/scripts/run_sbatch.sh"},
      "params": "e2e/1_sync/adapted/config/config.json",
      "repetitions": 5,
      "observe": [true, false],
      "max_parallel": 2
    }

Two words, two things: a **configuration** is S, A, H, D or G (the proposal's term), mapped to the
script that launches it; **params** is the pipeline's parameter file (CageFlow's JSON config).

``observe`` and ``max_parallel`` are optional (default ``[true]`` and 1). One parameter file per
campaign for now; ``plan`` already loops over a list of them, so several input cases later means
accepting a list in ``params``.

Everything a campaign makes lives in ``campaigns/<name>/``: ``campaign.json`` (one row per run),
``params/`` (generated parameter files), ``logs/`` (each job's stdout and stderr), ``runs/<job>_r0``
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
    for rel in [*spec["configurations"].values(), spec["params"]]:
        if not (ROOT / rel).is_file():
            raise SystemExit(f"{path}: {rel} does not exist under {ROOT}")
    return spec


def plan(spec: dict) -> list[dict]:
    """Every run of the campaign, in submission order.

    Runs that will be compared (the configurations and observe values of one repetition) are
    adjacent, so they run close together in time.

    Args:
        spec: A spec from ``load_spec``.

    Returns:
        One dict per run: configuration, script, params, observe, rep.
    """
    runs = []
    param_files = [spec["params"]]  # one input case today; a list here later
    for rep, params in itertools.product(range(1, spec["repetitions"] + 1), param_files):
        for letter, observe in itertools.product(spec["configurations"], spec["observe"]):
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


def params_for(run: dict, out: Path) -> Path:
    """The parameter file the run gets: the original, or a copy with ``observe`` false.

    Args:
        run: A row from ``plan``.
        out: The campaign's directory; copies go in ``out/params``.

    Returns:
        An absolute path.
    """
    original = ROOT / run["params"]
    if run["observe"]:
        return original
    copy = out / "params" / f"{original.stem}.observe-off.json"
    copy.parent.mkdir(parents=True, exist_ok=True)
    copy.write_text(json.dumps({**json.loads(original.read_text()), "observe": False}, indent=2))
    return copy


def submit(spec: dict, runs: list[dict], out: Path, dry_run: bool) -> list[str]:
    """Submit each run and append its row to ``out/campaign.json`` as soon as it is queued.

    Args:
        spec: The spec.
        runs: The rows from ``plan``.
        out: The campaign's directory.
        dry_run: Print the sbatch commands instead of running them. [for debugging]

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
            "-o", str(out / "logs" / "%j.out"),
            "-e", str(out / "logs" / "%j.err"),
            str(script), str(params_for(run, out)),
        ]
        if dry_run:
            print(f"cd {track} && {' '.join(cmd)}")
            continue
        # The results root goes in sbatch's own environment, which Slurm passes to the job by
        # default. Never as --export=...: that sets SLURM_EXPORT_ENV inside the job, and Dragon's
        # processes then fail to attach to its runtime and the run hangs (jobs 45394, 45405, 45425).
        env = {**os.environ, "CAGEFLOW_RESULTS_ROOT": str(runs_dir)}
        done = subprocess.run(cmd, cwd=track, env=env, capture_output=True, text=True, check=False)
        if done.returncode != 0:
            raise SystemExit(f"sbatch failed on run {i + 1}: {done.stderr.strip()}")
        job = done.stdout.strip().split(";")[0]
        rows.append({**run, "job": job, "results": str(runs_dir / f"{job}_r0")})
        (out / "campaign.json").write_text(json.dumps({"spec": spec, "runs": rows}, indent=2))
        print(f"{job}  {run['configuration']}  {run['params']}  observe={run['observe']}  "
              f"rep {run['rep']}")
    return [r["job"] for r in rows]


def submit_comparison(spec: dict, jobs: list[str], out: Path, dry_run: bool) -> str | None:
    """Queue the campaign's last job: build the comparison and post it, once every run has ended.

    A one-CPU job on the cpu partition (no GPU, so it preempts no one), started by Slurm only
    after all of ``jobs`` end, however each one ended (``afterany``). Nothing waits on the login
    node meanwhile. It runs the same python as this script, the pipeline's venv, where AEH is.

    Args:
        spec: The spec, with the campaign's final name.
        jobs: The runs' job ids.
        out: The campaign's directory.
        dry_run: Print the sbatch command instead of running it.

    Returns:
        The comparison job's id, or None on a dry run.

    Raises:
        SystemExit: If sbatch fails.
    """
    env_file = os.environ.get("FLOWGENTIC_ENV_FILE") or str(ROOT / ".env")
    compare = (
        f"{sys.executable} -m aeh.observe.reports.campaign {out / 'campaign.json'} "
        f"--discord --env-file {env_file}"
    )
    cmd = [
        "sbatch", "--parsable",
        "-p", "cpu", "-c", "1", "--mem=2G", "-t", "00:15:00",
        "-J", f"{spec['name']}-compare",
        f"--dependency=afterany:{':'.join(jobs) or 'none'}",
        "-o", str(out / "logs" / "compare-%j.out"),
        "-e", str(out / "logs" / "compare-%j.err"),
        "--wrap", compare,
    ]
    if dry_run:
        print(f"cd {ROOT} && {' '.join(cmd)}")
        return None
    done = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise SystemExit(f"sbatch failed on the comparison job: {done.stderr.strip()}")
    return done.stdout.strip().split(";")[0]


def main() -> None:
    """Parse the command line, plan the campaign, and submit it."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("spec", type=Path)
    parser.add_argument("--dry-run", action="store_true", help="print, submit nothing")
    args = parser.parse_args()
    spec = load_spec(args.spec)
    spec["name"] = f"{spec['name']}-{uuid.uuid4().hex[:6]}"  # never taken
    out = ROOT / "campaigns" / spec["name"]
    runs = plan(spec)
    print(f"{spec['name']}: {len(runs)} runs, at most {spec['max_parallel']} at once")
    jobs = submit(spec, runs, out, args.dry_run)
    compare = submit_comparison(spec, jobs, out, args.dry_run)
    if args.dry_run:
        return
    print(f"{compare}  comparison (cpu partition, after every run ends)")
    discord.load_env_file(os.environ.get("FLOWGENTIC_ENV_FILE") or ROOT / ".env")
    discord.campaign(f"{spec['name']} submitted", f"{len(jobs)} runs (jobs {jobs[0]} to "
                     f"{jobs[-1]})")


if __name__ == "__main__":
    main()
