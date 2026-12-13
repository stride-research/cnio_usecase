"""Submit a campaign: one parameter file, run several times (per configuration and observe value),
one Slurm job each, at most ``max_parallel`` running at once.

Usage, on the cluster's login node (it calls sbatch), from ~/software/cnio_usecase::
    python3 e2e/campaign.py campaigns/specs/pilot-overhead.json            # submit
    python3 e2e/campaign.py campaigns/specs/pilot-overhead.json --dry-run  # print, submit nothing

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
accepting a list in ``params``. Writes
``campaigns/<name>/campaign.json``, one row per run, which ``python -m aeh.observe.compare`` reads.

How the limit works: job i is named ``<name>-<i % max_parallel>`` and submitted with
``--dependency=singleton``, and Slurm runs at most one job per name at a time.

Stdlib only, like check_science.py, so the login node's python3 runs it without the venv.
"""

from __future__ import annotations

import argparse
import itertools
import json
import subprocess
import sys
from pathlib import Path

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


def submit(spec: dict, runs: list[dict], out: Path, dry_run: bool) -> None:
    """Submit each run and append its row to ``out/campaign.json`` as soon as it is queued.

    Args:
        spec: The spec.
        runs: The rows from ``plan``.
        out: The campaign's directory.
        dry_run: Print the sbatch commands instead of running them. [for debugging]

    Raises:
        SystemExit: If sbatch fails; the rows submitted so far stay in campaign.json.
    """
    rows: list[dict] = []
    (out / "logs").mkdir(parents=True, exist_ok=True)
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
        done = subprocess.run(cmd, cwd=track, capture_output=True, text=True, check=False)
        if done.returncode != 0:
            raise SystemExit(f"sbatch failed on run {i + 1}: {done.stderr.strip()}")
        job = done.stdout.strip().split(";")[0]
        rows.append({**run, "job": job, "results": str(track / "results" / f"{job}_r0")})
        (out / "campaign.json").write_text(json.dumps({"spec": spec, "runs": rows}, indent=2))
        print(f"{job}  {run['configuration']}  {run['params']}  observe={run['observe']}  "
              f"rep {run['rep']}")


def main() -> None:
    """Parse the command line, plan the campaign, and submit it."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("spec", type=Path)
    parser.add_argument("--dry-run", action="store_true", help="print, submit nothing")
    args = parser.parse_args()
    spec = load_spec(args.spec)
    out = ROOT / "campaigns" / spec["name"]
    if (out / "campaign.json").exists() and not args.dry_run:
        sys.exit(f"{out}/campaign.json exists: pick a new name, or delete it to resubmit")
    runs = plan(spec)
    print(f"{spec['name']}: {len(runs)} runs, at most {spec['max_parallel']} at once")
    submit(spec, runs, out, args.dry_run)


if __name__ == "__main__":
    main()
