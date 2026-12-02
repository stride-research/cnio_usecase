"""Entry point. Replaces adapted/src/main.py. JAVIER'S FILE.

Everything here is system work: engine setup, environment, logging, metrics,
notifications. There is no science in this file and no pipeline shape: the
shape is one import, from `pipeline.py` (sibling of this file). Compare with today's
`adapted/src/main.py`, where the eight `state = await <step>.run(...)` lines
are both the shape and the only place a new step could be added.

What stayed identical to today, because all of it was learned the hard way:
  * `import dragon` before mp.set_start_method("dragon")
  * sys.path gets cageflow_dir AND cage_designer_path in the PARENT, not just in
    worker bodies: some of her parent-side helpers (_n_to_materialize ->
    _prescore_rank_key) do `from src.cbeta_interface import ...` internally
    (job 24018 crashed without it)
  * attach_log_file() is called AGAIN after WorkflowEngine.create(), because
    Dragon's bring-up calls basicConfig(force=...) and drops handlers it did
    not install (job 24196)
  * CageFlow-owned defaults are resolved HERE and written into config, so no
    worker body ever references the CageFlow module for a constant (job 24049
    hung every run on exactly that)
  * FLOWGENTIC_ENV_FILE, so run_sbatch.sh can say where .env is rather than
    relying on a computed fallback

WHY THE FUNNEL IS BUILT FROM FILES, NOT FROM A RETURN VALUE: the pipeline
wiring (`pipeline.py`) returns nothing. A typed "run result" dataclass
was tried and dropped -- it is a contract between her wiring and this file,
and its "one value per stage" shape stops being true the moment a stage fans
out per candidate. Reading `history.jsonl` and the run's AEH events (rebuilt into tasks)
instead is the pattern for the funnel below, and it needs no CageFlow import at all.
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
from rhapsody.backends import DragonExecutionBackendV1

import aeh.contract.ids
import aeh.handle.handle
import aeh.handle.worker
import aeh.observe.events.emitter
import aeh.observe.events.reader
import aeh.observe.events.sink
import aeh.observe.notify.discord
import aeh.observe.run.manifest
import aeh.observe.sources.asyncflow
import aeh.observe.state.rebuild
import aeh.observe.state.task

# main.py lives at src/main.py -- .parent.parent, not .parent, to land on the
# track root, matching run_sbatch.sh's $FG_DIR. Confirmed broken the hard way
# while this code still lived at e2e/1_sync/temp/ (before that directory was
# renamed to adapted/, replacing the old PipelineState version wholesale once
# parity re-confirmed): job 24307 ran clean but wrote cageflow.log/
# history.jsonl/compute_stats.json to src/results/ while run_sbatch.sh's
# OUT_DIR pre-created and expected <track_root>/results/ -- two independently-
# computed paths silently diverging, the exact failure mode already documented
# elsewhere in this project (three pieces, nothing checks they agree). Science
# was unaffected (parity confirmed against that run's output, and again after
# the fix, job 24309); only the output LOCATION was wrong.
HERE = Path(__file__).resolve().parent.parent
CONFIG_PATH = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "config" / "config.json"

ENV_PATH = (Path(os.environ["FLOWGENTIC_ENV_FILE"])
            if os.environ.get("FLOWGENTIC_ENV_FILE")
            else HERE.parent.parent.parent / ".env")
load_dotenv(ENV_PATH)


def load_config() -> dict:
    """Science parameters from the file; deployment paths at runtime.

    Same split as today: a committed config works under whoever's home it runs
    in, so the deployment-location keys are deliberately absent from the file
    and are overwritten here. They come from CNIO_SOFTWARE_DIR, which
    run_sbatch.sh exports (default ~/software) and records in env_snapshot.txt.
    No fallback here, for the same reason as out_dir below.
    """
    cfg = json.loads(CONFIG_PATH.read_text())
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
        # run_sbatch.sh owns this, and there is deliberately NO fallback: a second
        # locally-computed path here is exactly how job 24307 silently wrote to
        # src/results/ while the launch script expected <track_root>/results/, and
        # how a CI run wrote its whole output into a scratch clone that was then
        # deleted. Both exited 0. If this KeyErrors, the caller didn't export
        # CAGEFLOW_OUT_DIR -- that is the bug, and it should be loud.
        "out_dir": os.environ["CAGEFLOW_OUT_DIR"],
    })
    return cfg


DEFAULT_PRESCORE_CHUNKS = 8


def resolve_prescore_chunks(config: dict) -> int:
    """Validate config["prescore_chunks"] and warn if it oversubscribes the job.

    The count is an experiment parameter, not a property of the allocation: it fixes how many
    prescore tasks exist and what their ids are, so changing `-c` cannot change either.

    Args:
        config: The loaded config. Gets `prescore_chunks` set to the default when absent.

    Returns:
        The validated chunk count.

    Raises:
        ValueError: If the value is not a positive integer.
    """
    chunks = config.setdefault("prescore_chunks", DEFAULT_PRESCORE_CHUNKS)
    if isinstance(chunks, bool) or not isinstance(chunks, int) or chunks < 1:
        raise ValueError(f"prescore_chunks must be a positive integer, got {chunks!r}")

    cpus_raw = os.environ.get("SLURM_CPUS_PER_TASK")
    if cpus_raw is not None and cpus_raw.isdigit() and chunks > int(cpus_raw):
        logging.warning(
            f"prescore_chunks={chunks} exceeds the job's {cpus_raw} CPUs "
            f"(SLURM_CPUS_PER_TASK): prescore tasks will contend for cores")
    return chunks


def rebuild_run_tasks(
    events_dir: Path,
) -> dict[aeh.contract.ids.TaskId, aeh.observe.state.task.Task]:
    """Rebuild every task of this run from the event files in ``events_dir``.

    A broken lifecycle or unreadable events do not fail the run, whose science is done by now:
    they are logged as errors and the result is empty.

    Args:
        events_dir: The run's ``events`` directory: the parent's file and one per worker process.

    Returns:
        The tasks by id; empty if the events could not be rebuilt.
    """
    events = []
    for path in sorted(events_dir.glob("*.jsonl")):
        result = aeh.observe.events.reader.read_events(path)
        if result.incomplete or result.bad_lines:
            logging.warning(f"[aeh] {path.name}: incomplete={result.incomplete}, "
                            f"unparsable lines={result.bad_lines}")
        events += result.events
    try:
        tasks = aeh.observe.state.rebuild.rebuild_tasks(events)
    except (aeh.observe.state.task.IllegalTransition, ValueError) as err:
        logging.error(f"[aeh] could not rebuild tasks from {len(events)} events: {err}")
        return {}
    logging.info(f"[aeh] rebuilt {len(tasks)} tasks from {len(events)} events")
    return tasks


def _funnel(out_dir: Path, tasks: dict) -> dict:
    """The Discord summary, read from her documented output files and the rebuilt
    tasks, not from a return value. Same field names/shape `metrics/collect.py`
    already reads out of `history.jsonl` (one record per (dock, stage-outcome),
    last status per dock-index wins).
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
    n_rosetta = sum(1 for t in tasks.values() if t.stage == "score_with_rosetta")

    return {
        "docks": len(last_status),
        "selected": sum(1 for s in last_status.values() if s in selected_statuses),
        "designed": sum(1 for s in last_status.values()
                        if s in {"designed", "rosetta_scored", "folded"}),
        "scored": n_rosetta,
        "folded": sum(n_folded_by_dock.values()),
        # "exported" is not in history.jsonl (export_af3_jobs writes no history
        # record of its own) -- main() fills it in from qualifying_sequences.csv
        # after this function returns.
    }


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


def write_run_manifest(out_dir: Path, config: dict) -> None:
    """Write ``manifest.json`` describing this run next to its results.

    Reads the ``env_snapshot.txt`` that run_sbatch.sh wrote into ``out_dir`` before starting.

    Args:
        out_dir: The run's results directory.
        config: The loaded config, searched for ``*_seed`` keys.

    Raises:
        SystemExit: If env_snapshot.txt is missing or has no ``aeh`` checkout line, which means
            the run was not started through run_sbatch.sh.
    """
    snapshot_path = out_dir / "env_snapshot.txt"
    try:
        snapshot = aeh.observe.run.manifest.read_env_snapshot(snapshot_path)
        manifest = aeh.observe.run.manifest.build_manifest(
            config="S",
            config_path=CONFIG_PATH,
            snapshot=snapshot,
            seeds={k: v for k, v in config.items() if k.endswith("_seed") and isinstance(v, int)},
            request={k: os.environ[v] for k, v in _SLURM_REQUEST.items() if v in os.environ},
            backend=aeh.observe.run.manifest.Backend(name="DragonExecutionBackendV1"),
            cache=aeh.observe.run.manifest.CacheState(cache="unknown", warmup=False),
        )
    except (FileNotFoundError, ValueError) as err:
        raise SystemExit(f"cannot write the run manifest: {err}. Start through run_sbatch.sh")
    aeh.observe.run.manifest.write_manifest(manifest, out_dir)


async def main():
    mp.set_start_method("dragon")

    config = load_config()
    out_dir = Path(config["out_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)

    log_path = out_dir / "cageflow.log"
    logging.basicConfig(level=logging.INFO, format=aeh.handle.worker.LOG_FORMAT,
                        handlers=[logging.StreamHandler()])
    aeh.handle.worker.attach_log_file(log_path)

    sys.path.insert(0, config["cageflow_dir"])
    sys.path.insert(0, config["cage_designer_path"])
    import CageFlow

    CageFlow.reset_history(out_dir)

    # Resolved here, in the parent, and written into config. A worker body that
    # reaches for CageFlow.DEFAULT_CROSS_CONTACT_DIST instead pickles the module
    # by reference, and the Dragon child cannot import it back: the task
    # submits, the child launches, and the future never resolves (job 24049).
    config.setdefault("cross_contact_dist", CageFlow.DEFAULT_CROSS_CONTACT_DIST)
    config.setdefault("cross_clash_dist", 3.0)
    resolve_prescore_chunks(config)

    write_run_manifest(out_dir, config)

    job_id = os.environ.get("CAGEFLOW_RUN_ID", os.environ.get("SLURM_JOB_ID", "local"))
    t0 = time.monotonic()
    aeh.observe.notify.discord.run_started(job_id=job_id, node=socket.gethostname(), config=config)

    backend = await DragonExecutionBackendV1()
    flow = await WorkflowEngine.create(backend=backend)
    # Again: Dragon's bring-up above calls basicConfig(force=...) and drops
    # handlers it did not install, so without this cageflow.log holds only the
    # few lines written before this point (job 24196).
    aeh.handle.worker.attach_log_file(log_path)

    # AsyncFlow's telemetry is the only place that knows when a task became ready, was queued,
    # submitted and started on the backend, and it also carries node and GPU utilization samples.
    # The bridge writes all of it as AEH events, through the same Emitter as the Handle.
    events_dir = out_dir / "events"
    events_dir.mkdir(parents=True, exist_ok=True)
    for stale in events_dir.glob("*.jsonl"):
        stale.unlink()
    # One file per process, named so that pids from different nodes cannot collide. Every writer
    # in this process (the AsyncFlow bridge and the Handle) goes through one Emitter and one
    # counter. Each worker process writes its own worker-<host>-<pid>.jsonl in the same directory.
    events_sink = aeh.observe.events.sink.JsonlSink(
        events_dir / f"{socket.gethostname()}-{os.getpid()}.jsonl"
    )
    emitter = aeh.observe.events.emitter.Emitter(job_id, events_sink.write)
    bridge = aeh.observe.sources.asyncflow.AsyncFlowBridge(emitter)
    telemetry = await aeh.observe.sources.asyncflow.attach(
        flow, bridge, resource_poll_interval=config.get("telemetry_poll_s", 30.0)
    )

    handle = aeh.handle.handle.Handle(
        flow, config, out_dir,
        emitter=emitter,
        events_dir=events_dir,
        sys_paths=(config["cageflow_dir"], config["cage_designer_path"]),
        log_path=log_path,
    )

    # The pipeline shape lives in pipeline.py, a sibling of this file -- not
    # inside stages/ (that package is science only) and not here (this file
    # names it once and never expresses the order itself).
    from pipeline import cageflow

    # Everything from here down is wrapped: a crash in cageflow() itself, or in the
    # wrap-up below it, previously propagated silently -- run_finished() only fires
    # on a successful return, so nothing ever posted and flow.shutdown() never ran
    # either. Now: notify, re-raise (Slurm still sees the real nonzero exit and
    # sbatch.err still gets the full traceback -- this adds a notification, it does
    # not swallow the crash), and always shut the engine down.
    try:
        await cageflow(handle)

        # --------------------------------------------------------- wrap up
        table = CageFlow.build_sequence_table(out_dir)
        table.to_csv(out_dir / "qualifying_sequences.csv", index=False)
        CageFlow.style_sequence_table(table).to_html(out_dir / "qualifying_sequences.html")

        tasks = rebuild_run_tasks(events_dir)

        n_qualifying = max(0, len(table.index))
        funnel = _funnel(out_dir, tasks)
        funnel["exported"] = n_qualifying

        aeh.observe.notify.discord.run_finished(
            job_id=job_id, wall_s=time.monotonic() - t0, funnel=funnel, out_dir=out_dir)
    except Exception as exc:
        aeh.observe.notify.discord.run_failed(
            job_id=job_id, error=f"{type(exc).__name__}: {exc}", out_dir=out_dir)
        raise
    finally:
        # Telemetry first: AsyncFlow's shutdown() does not stop it, and its resource-polling
        # adapter keeps the process alive after the run (job 40951 hung 7 minutes, cancelled).
        # Stopping it emits SessionEnded, so the sink closes last.
        await telemetry.stop()
        await flow.shutdown()
        events_sink.close()


if __name__ == "__main__":
    asyncio.run(main())
