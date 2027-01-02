"""Entry point for configurations S and A. Javier's file: system work only.

No science and no pipeline shape lives here. The shape is one import, `cageflow` from
`pipeline.py`. This file owns: environment and config, engine setup, AEH observation (events and
manifest), notifications, and the wrap-up after the run.

Invariants learned the hard way (the job number is the run that exposed each one):

Startup order
  * `import dragon` before `mp.set_start_method("dragon")`.
  * `sys.path` gets `cageflow_dir` AND `cage_designer_path` in the PARENT, not only in workers:
    parent-side helpers (`_n_to_materialize` -> `_prescore_rank_key`) do
    `from src.cbeta_interface import ...` internally (job 24018).
  * `attach_log_file()` runs again after `WorkflowEngine.create()`: Dragon's bring-up calls
    `basicConfig(force=...)` and drops handlers it did not install (job 24196).

Config and paths
  * CageFlow-owned defaults are resolved here and written into the config, so no worker body
    references the CageFlow module for a constant. A module reference pickles by reference, the
    Dragon child cannot import it, and the run hangs (job 24049).
  * `out_dir` comes from `CAGEFLOW_OUT_DIR` with no fallback. A second, locally computed path once
    wrote a run into `src/results/` while `run_sbatch.sh` expected `<track_root>/results/`
    (job 24307).
  * `FLOWGENTIC_ENV_FILE` says where `.env` is, so no computed fallback is relied on.

Shutdown
  * Stop telemetry before `flow.shutdown()`: shutdown does not stop AsyncFlow's resource poller,
    and the process hung for 7 minutes (job 40951).
  * Keep `telemetry_poll_s` short (5 s). RHAPSODY 0.6.0's Dragon telemetry adapter only notices
    `stop()` after its next sample, and Dragon cannot exit until its sampling processes stop, so
    every observing run lingered up to one poll interval after shutdown: with 30 s, the overhead
    pilot's observing runs all ended on the next 30 s tick (campaign pilot-overhead-f2a759).

The Discord funnel is built from files, not from a return value: `pipeline.py` returns nothing.
A typed "run result" was tried and dropped, because its "one value per stage" shape stops being
true when a stage fans out per candidate. The funnel reads `history.jsonl` and the run's AEH
events, rebuilt into tasks.
"""

from __future__ import annotations

import asyncio
import json
import logging
import multiprocessing as mp
import os
import socket
import sys
import time
from pathlib import Path

import dragon  # noqa: F401  (must be imported before mp.set_start_method("dragon"))

from dotenv import load_dotenv
from radical.asyncflow import WorkflowEngine
from rhapsody.backends import DragonExecutionBackend

from utils import dragon_affinity_cap  # sizes the Batch pool (job's CPUs, batch_workers); before the backend

from aeh.contract.ids import TaskId
from aeh.handle.handle import Handle
from aeh.handle.worker import LOG_FORMAT, attach_log_file
from aeh.observe.events.emitter import Emitter
from aeh.observe.events.reader import read_run_events
from aeh.observe.events.schema import Outcome, RunEvent, Source
from aeh.observe.events.sink import JsonlSink
from aeh.observe.notify import discord
from aeh.observe.run.manifest import (
    Backend,
    CacheState,
    build_manifest,
    read_env_snapshot,
    write_manifest,
)
from aeh.observe.sources.asyncflow import AsyncFlowBridge
from aeh.observe.sources.memory import JobMemoryWatch
from aeh.observe.sources.asyncflow import attach as attach_telemetry
from aeh.observe.state.rebuild import rebuild_tasks
from aeh.observe.state.task import IllegalTransition, Task
from aeh.observe.timing.clock import stamp

# main.py lives at pipeline/src/main.py: .parent.parent is pipeline/ (run_sbatch.sh's $FG_DIR), and
# its parent is the repository root, where .env lives.
HERE = Path(__file__).resolve().parent.parent
CONFIG_PATH = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "config" / "config.json"

ENV_PATH = (Path(os.environ["FLOWGENTIC_ENV_FILE"])
            if os.environ.get("FLOWGENTIC_ENV_FILE")
            else HERE.parent / ".env")
load_dotenv(ENV_PATH)

DEFAULT_PRESCORE_CHUNKS = 8

# Slurm variables that describe the allocation, recorded in the manifest when set.
_SLURM_REQUEST = {
    "account": "SLURM_JOB_ACCOUNT",
    "partition": "SLURM_JOB_PARTITION",
    "qos": "SLURM_JOB_QOS",
    "nodes": "SLURM_JOB_NUM_NODES",
    "cpus_per_task": "SLURM_CPUS_PER_TASK",
    "mem_per_node_mb": "SLURM_MEM_PER_NODE",
    "gpus_on_node": "SLURM_GPUS_ON_NODE",
}


# ----------------------------------------------------------------------------------- config ---
# Keys main.py adds at run time: where the tools are installed, and where the run writes.
DEPLOYMENT_KEYS = (
    "cageflow_dir", "cage_designer_path", "mpnn_dir", "scaffold_pdb",
    "colabfold_bin", "colabfold_data", "colabfold_python", "out_dir",
)


def read_sections(path: Path) -> tuple[dict, dict]:
    """Read a parameter file's ``science`` and ``run`` sections.

    ``science``: what the pipeline computes (the input case, sizes, cutoffs, models, seeds);
    changing one changes the results, so the science check hashes exactly this section. ``run``:
    how it executes (observation, pool size, fan-out width, threads, time limits); changing one
    must not change the results. ``_``-prefixed keys are comments.

    Args:
        path: The parameter file, e.g. ``config/config.json``.

    Returns:
        ``(science, run)``.

    Raises:
        ValueError: If the file is not split into the two sections, or a key is in both.
    """
    raw = json.loads(path.read_text())
    unknown = {k for k in raw if not k.startswith("_")} - {"science", "run"}
    if unknown or "science" not in raw:
        raise ValueError(f"{path}: expected sections 'science' and 'run', found {sorted(unknown)}")
    science, run = raw["science"], raw.get("run", {})
    both = set(science) & set(run)
    if both:
        raise ValueError(f"{path}: {sorted(both)} in both 'science' and 'run'")
    return science, run


def load_config() -> tuple[dict, set[str]]:
    """The parameters the stages receive, flat, plus which of them are science.

    The file has a ``science`` and a ``run`` section (``read_sections``); the stages and CageFlow
    read one flat dict, so the two are merged here. A committed config works under whoever's home
    it runs in, so the deployment-location keys are deliberately absent from the file and are
    written here. They come from CNIO_SOFTWARE_DIR, which run_sbatch.sh exports (default
    ~/software) and records in env_snapshot.txt.

    Returns:
        ``(config, science_keys)``.
    """
    science, run = read_sections(CONFIG_PATH)
    cfg = {**science, **run}
    software = Path(os.environ["CNIO_SOFTWARE_DIR"])
    cageflow_dir = software / "CageFlow"
    colabfold = software / "localcolabfold_install" / "localcolabfold"
    cfg.update({
        "cageflow_dir": str(cageflow_dir),
        "cage_designer_path": str(software / "ProteinBuilder"),
        "mpnn_dir": str(software / "ProteinMPNN"),
        "scaffold_pdb": str(cageflow_dir / "scaffolds" / "5dii_trimer.pdb"),
        "colabfold_bin": str(colabfold / "colabfold-conda" / "bin" / "colabfold_batch"),
        "colabfold_data": str(colabfold / "colabfold"),
        "colabfold_python": str(colabfold / "colabfold-conda" / "bin" / "python"),
        # No fallback: if this KeyErrors, the caller did not export CAGEFLOW_OUT_DIR, and that
        # is the bug (see "Config and paths" in the module docstring).
        "out_dir": os.environ["CAGEFLOW_OUT_DIR"],
    })
    return cfg, set(science)


def resolve_prescore_chunks(config: dict) -> int:
    """Validate ``config["prescore_chunks"]``, setting the default when absent.

    The count is an experiment parameter, not a property of the allocation: it fixes how many
    prescore tasks exist and what their ids are.

    Args:
        config: The loaded config.

    Returns:
        The validated chunk count.

    Raises:
        ValueError: If the value is not a positive integer.
    """
    chunks = config.setdefault("prescore_chunks", DEFAULT_PRESCORE_CHUNKS)
    if isinstance(chunks, bool) or not isinstance(chunks, int) or chunks < 1:
        raise ValueError(f"prescore_chunks must be a positive integer, got {chunks!r}")
    return chunks


# Defaults main.py fills in, and which section they belong to.
SCIENCE_DEFAULTS = {"cross_contact_dist", "cross_clash_dist"}


def write_effective_config(out_dir: Path, config: dict, science_keys: set[str]) -> None:
    """Write the configuration the stages actually receive to ``config.used.json``, by section.

    run_sbatch.sh copies the input file there before the run; this replaces it with the effective
    config: the file's parameters plus every default resolved here and the deployment paths, in
    three sections. ``science`` is the file's science section plus the science defaults
    (``cross_contact_dist``, ``cross_clash_dist``); ``run`` is everything else that is not a
    deployment path (``prescore_chunks``, ``observe``...); ``deployment`` holds the paths. The
    input file stays identifiable through ``config_name`` and ``config_sha256`` in the manifest.

    Args:
        out_dir: The run's results directory.
        config: The flat config after every runtime addition and default.
        science_keys: The keys of the file's science section.
    """
    science = science_keys | SCIENCE_DEFAULTS
    sections = {
        "science": {k: v for k, v in config.items() if k in science},
        "run": {
            k: v for k, v in config.items() if k not in science and k not in DEPLOYMENT_KEYS
        },
        "deployment": {k: v for k, v in config.items() if k in DEPLOYMENT_KEYS},
    }
    (Path(out_dir) / "config.used.json").write_text(json.dumps(sections, indent=2) + "\n")


def resolve_observe(config: dict) -> bool:
    """Whether AEH observes this run; False only for the overhead pilot's off runs.

    ``CAGEFLOW_OBSERVE`` (``1`` or ``0``), set by campaigns/campaign.py in sbatch's environment, wins
    over ``config["observe"]`` and is written back into ``config``, so the run's config.used.json
    records what it actually did. Without either, a run observes.

    Args:
        config: The loaded config; ``observe`` is updated when the variable is set.

    Returns:
        Whether to observe.

    Raises:
        ValueError: If the variable is not 0 or 1, or the config's value is not a boolean.
    """
    env = os.environ.get("CAGEFLOW_OBSERVE")
    if env is not None:
        if env not in ("0", "1"):
            raise ValueError(f"CAGEFLOW_OBSERVE must be 0 or 1, got {env!r}")
        config["observe"] = env == "1"
    observe = config.get("observe", True)
    if not isinstance(observe, bool):
        raise ValueError(f"observe must be true or false, got {observe!r}")
    return observe


# ------------------------------------------------------------------------------ run record ---
def resolve_configuration() -> str:
    """The experiment configuration: ``CAGEFLOW_CONFIGURATION`` (S or A), S when unset.

    campaigns/campaign.py sets it per run from the spec's ``configurations`` letters, in sbatch's
    environment, like ``CAGEFLOW_OBSERVE``. It is written to the manifest, which the campaign
    comparison checks against what it submitted.

    Returns:
        ``S`` or ``A``.

    Raises:
        ValueError: If the variable holds anything else.
    """
    value = os.environ.get("CAGEFLOW_CONFIGURATION", "S")
    if value not in ("S", "A"):
        raise ValueError(f"CAGEFLOW_CONFIGURATION must be S or A, got {value!r}")
    return value


def write_run_manifest(out_dir: Path, config: dict, configuration: str) -> None:
    """Write ``manifest.json`` describing this run next to its results.

    Reads the ``env_snapshot.txt`` that run_sbatch.sh wrote into ``out_dir`` before starting.

    Args:
        out_dir: The run's results directory.
        config: The loaded config, searched for ``*_seed`` keys.
        configuration: ``S`` or ``A``, from ``resolve_configuration``.

    Raises:
        SystemExit: If env_snapshot.txt is missing or has no ``aeh`` checkout line, which means
            the run was not started through run_sbatch.sh.
    """
    try:
        snapshot = read_env_snapshot(out_dir / "env_snapshot.txt")
        manifest = build_manifest(
            config=configuration,
            config_path=CONFIG_PATH,
            snapshot=snapshot,
            seeds={k: v for k, v in config.items() if k.endswith("_seed") and isinstance(v, int)},
            request={k: os.environ[v] for k, v in _SLURM_REQUEST.items() if v in os.environ},
            backend=Backend(name="DragonExecutionBackend"),
            cache=CacheState(cache="unknown", warmup=False),  # open question #27
            # Free text from the config's run section, for whatever a run needs to say about
            # itself that no field covers. Never read by code.
            policy={"notes": config.get("notes", "")},
        )
    except (FileNotFoundError, ValueError) as err:
        raise SystemExit(f"cannot write the run manifest: {err}. Start through run_sbatch.sh")
    write_manifest(manifest, out_dir)


def rebuild_run_tasks(events_dir: Path) -> dict[TaskId, Task]:
    """Rebuild every task of this run from the event files in ``events_dir``.

    A broken lifecycle or unreadable events do not fail the run, whose science is done by now:
    they are logged as errors and the result is empty.

    Args:
        events_dir: The run's ``events`` directory: the parent's file and one per worker process.

    Returns:
        The tasks by id; empty if the events could not be rebuilt.
    """
    run = read_run_events(events_dir)
    for problem in run.problems:
        logging.warning(f"[aeh] {problem}")
    events = run.events
    try:
        tasks = rebuild_tasks(events)
    except (IllegalTransition, ValueError) as err:
        logging.error(f"[aeh] could not rebuild tasks from {len(events)} events: {err}")
        return {}
    logging.info(f"[aeh] rebuilt {len(tasks)} tasks from {len(events)} events")
    return tasks


def _funnel(out_dir: Path, tasks: dict[TaskId, Task] | None) -> dict:
    """The Discord summary, from her documented output files and the rebuilt tasks.

    ``history.jsonl`` has one record per (dock, stage-outcome); the last status per dock index
    wins. With ``tasks`` None (observation off, so no events) the ``scored`` count is left out.
    """
    history_path = out_dir / "history.jsonl"
    records = ([json.loads(line) for line in history_path.read_text().splitlines() if line.strip()]
               if history_path.exists() else [])

    last_status: dict[int, str] = {}
    n_folded_by_dock: dict[int, int] = {}
    for rec in records:
        idx = rec.get("dock_index")
        if idx is None:
            continue
        last_status[idx] = rec.get("status", last_status.get(idx))
        n_folded_by_dock[idx] = (rec.get("design") or {}).get("n_folded", n_folded_by_dock.get(idx, 0))

    selected_statuses = {"designed", "design_failed", "rosetta_scored", "folded"}
    funnel = {
        "docks": len(last_status),
        "selected": sum(1 for s in last_status.values() if s in selected_statuses),
        "designed": sum(1 for s in last_status.values()
                        if s in {"designed", "rosetta_scored", "folded"}),
    }
    if tasks is not None:
        funnel["scored"] = sum(1 for t in tasks.values() if t.sub_stage == "score_with_rosetta")
    funnel["folded"] = sum(n_folded_by_dock.values())
    # "exported" is not in history.jsonl (export_af3_jobs writes no record of its own);
    # main() fills it in from qualifying_sequences.csv.
    return funnel


def emit_run_event(emitter: Emitter, observe: bool, etype: RunEvent, **attrs: str) -> None:
    """Write ``run_started`` or ``run_ended`` as the driver. Nothing when observation is off.

    Args:
        emitter: This process's emitter.
        observe: Whether observation is on.
        etype: ``run_started`` or ``run_ended``.
        **attrs: Details; ``outcome`` for ``run_ended``.
    """
    if observe:
        emitter.emit(event_type=etype, source=Source.DRIVER, stamp=stamp(), attrs=dict(attrs))


# ------------------------------------------------------------------------------------- main ---
async def main():
    mp.set_start_method("dragon")

    # 1. Config, output directory, logging.
    config, science_keys = load_config()
    out_dir = Path(config["out_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)

    log_path = out_dir / "cageflow.log"
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT, handlers=[logging.StreamHandler()])
    attach_log_file(log_path)

    # 2. Observation starts here, so the run's wall time includes the setup below. One file per
    #    process, named so pids from different nodes cannot collide: this process writes
    #    <host>-<pid>.jsonl, each worker process writes worker-<host>-<pid>.jsonl. The AsyncFlow
    #    bridge, the Handle and this driver share one Emitter, so one counter numbers all of this
    #    process's events. With observe off nothing is created or attached: no directory, no sink,
    #    no telemetry, no events.
    observe = resolve_observe(config)
    configuration = resolve_configuration()
    if not observe:
        logging.warning("[aeh] observation is OFF (config observe=false): overhead pilot run, "
                        "no events, no AsyncFlow telemetry")
    job_id = os.environ.get("CAGEFLOW_RUN_ID", os.environ.get("SLURM_JOB_ID", "local"))
    events_dir = out_dir / "events"
    events_sink = None
    if observe:
        events_dir.mkdir(parents=True, exist_ok=True)
        for stale in events_dir.glob("*.jsonl"):
            stale.unlink()
        events_sink = JsonlSink(events_dir / f"{socket.gethostname()}-{os.getpid()}.jsonl")
    emitter = Emitter(job_id, events_sink.write if events_sink else (lambda event: None))
    emit_run_event(emitter, observe, RunEvent.RUN_STARTED)

    # 3. CageFlow on sys.path, and the defaults it owns, resolved here (see the module docstring).
    sys.path.insert(0, config["cageflow_dir"])
    sys.path.insert(0, config["cage_designer_path"])
    import CageFlow

    CageFlow.reset_history(out_dir)
    config.setdefault("cross_contact_dist", CageFlow.DEFAULT_CROSS_CONTACT_DIST)
    config.setdefault("cross_clash_dist", 3.0)
    resolve_prescore_chunks(config)
    write_effective_config(out_dir, config, science_keys)

    # 4. Run record and start notification.
    write_run_manifest(out_dir, config, configuration)
    t0 = time.monotonic()
    discord.run_started(job_id=job_id, node=socket.gethostname())

    # 5. Engine. Re-attach the log file now that Dragon has started (job 24196).
    dragon_affinity_cap.set_workers(config.get("batch_workers"))  # per run; idle workers busy-wait
    backend = await DragonExecutionBackend()
    flow = await WorkflowEngine.create(backend=backend)
    attach_log_file(log_path)

    # 6. AsyncFlow telemetry carries ready/queued/submitted/started points and the node and GPU
    #    samples; the Handle writes the tasks' own events.
    telemetry = None
    # The job's memory over time (memory_sample events), from its cgroup; each payload's own memory
    # is sampled by the Handle's workers at the same interval.
    memory_poll_s = config.get("memory_poll_s", 1.0)
    memory_watch = JobMemoryWatch(emitter, poll_s=memory_poll_s) if observe else None
    if observe:
        telemetry = await attach_telemetry(
            flow, AsyncFlowBridge(emitter),
            resource_poll_interval=config.get("telemetry_poll_s", 5.0),
        )
        memory_watch.start()

    handle = Handle(
        flow, config, out_dir,
        emitter=emitter,
        events_dir=events_dir,
        sys_paths=(config["cageflow_dir"], config["cage_designer_path"]),
        log_path=log_path,
        observe=observe,
        memory_poll_s=memory_poll_s,
    )

    # The pipeline shape lives in pipeline.py: not in stages/ (science only), and not here.
    from pipeline import cageflow

    # 7. Run, wrap up, and always shut down. A crash anywhere in here posts a notification and
    #    re-raises, so Slurm still sees the nonzero exit and sbatch.err the full traceback.
    #    run_ended is written before the shutdown, which the run's wall time does not include. A
    #    crash before this point leaves run_started without run_ended, which reads as incomplete.
    outcome = Outcome.FAILED
    try:
        await cageflow(handle, configuration)

        table = CageFlow.build_sequence_table(out_dir)
        table.to_csv(out_dir / "qualifying_sequences.csv", index=False)
        CageFlow.style_sequence_table(table).to_html(out_dir / "qualifying_sequences.html")

        tasks = rebuild_run_tasks(events_dir) if observe else None
        funnel = _funnel(out_dir, tasks)
        funnel["exported"] = max(0, len(table.index))
        outcome = Outcome.COMPLETED

        discord.run_finished(
            job_id=job_id, wall_s=time.monotonic() - t0, funnel=funnel, out_dir=out_dir)
    except asyncio.CancelledError:
        outcome = Outcome.CANCELLED
        raise
    except Exception as exc:
        discord.run_failed(job_id=job_id, error=f"{type(exc).__name__}: {exc}", out_dir=out_dir)
        raise
    finally:
        if memory_watch is not None:
            memory_watch.stop()  # before run_ended, so no sample lands after the run's end
        emit_run_event(emitter, observe, RunEvent.RUN_ENDED, outcome=outcome.value)
        # Telemetry first (see "Shutdown" in the module docstring). Stopping it emits
        # SessionEnded, so the sink closes last.
        if telemetry is not None:
            await telemetry.stop()
        await flow.shutdown()
        if events_sink is not None:
            events_sink.close()


if __name__ == "__main__":
    asyncio.run(main())
