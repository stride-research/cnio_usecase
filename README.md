# cnio_usecase

CNIO's CageFlow pipeline, wrapped to run on HPC infrastructure via
[flowgentic](https://github.com/stride-research/flowgentic). This repo holds the
domain-specific glue, stage implementations, and configs; `flowgentic` holds the
reusable execution/metrics/orchestration layer.

## CI

CI runs the pipeline end to end as a GPU job on the cluster, through a
self-hosted runner. Because that job runs under a maintainer's cluster account,
CI only runs code that someone with write access has put in this repository.

- A pull request from a branch of this repository runs CI on every push. A new
  push cancels the run in progress and its cluster job.
- A pull request from a fork never runs on the cluster. The job is skipped, and
  maintainers do not approve workflow runs for fork pull requests.
- A maintainer can run CI on any branch, tag, or commit of this repository from
  the Actions tab: open "CageFlow CI", choose "Run workflow", and enter the ref.
  The same works from the command line with
  `gh workflow run ci.yml -f ref=<branch>`.
- To test a fork pull request, a maintainer reviews it, pushes the reviewed
  commits to a branch in this repository, and runs CI on that branch.

Contribution guide — TODO, coming soon.

## Config conventions

These hold for `e2e/*/config/config.json` and are relied on by the code, not just habit:

- **Two sections: `science` and `run`.** `science` is what the pipeline computes (the input case,
  sizes, cutoffs, models, seeds): changing one changes the results, and `check_science.py` hashes
  exactly this section. `run` is how it executes (`observe`, `batch_workers`, `prescore_chunks`,
  `fold_timeout_s`): changing one must not change the results. A key goes in `run` only when a run
  shows it is result-neutral; `mpnn_force_cpu` and `mpnn_threads` stay in `science` until then.
  `main.py` merges the two for the stages and writes `config.used.json` as `science`, `run` and
  `deployment`. Configs: `config.json` (probe scale), `config.debug.json` (smallest),
  `config.big.json` (production scale: hours to more than a day on one GPU).

- **Seeds end in `_seed`** (`rosetta_seed`, `fold_seed`) and are integers. `main.py` collects every
  such key into the run manifest, so a new seed is recorded as soon as it is named this way.
- **Durations in seconds end in `_s`** (`fold_timeout_s`, `telemetry_poll_s`, `memory_poll_s`).
- **`observe` is the one switch for AEH observation** (in `run`). `true` for normal runs. `false`
  writes no events, in the parent or any worker, attaches no AsyncFlow telemetry, and changes nothing
  else. It exists for the overhead pilot, which sets it per run with `CAGEFLOW_OBSERVE`;
  `config.used.json` records what each run did.
- **Keys start with their stage** (`rosetta_*`, `fold_*`, `mpnn_*`, `postredesign_*`, `prescore_*`).
- **Every key is explicit.** Nothing relies on a default buried in code, so the file alone says what
  ran. `_README` in the file explains where each value came from.
- **Deployment locations never go in the file** (`cageflow_dir`, `cage_designer_path`, `mpnn_dir`,
  `scaffold_pdb`, `colabfold_*`, `out_dir`). `load_config()` overwrites them from
  `CNIO_SOFTWARE_DIR` and `CAGEFLOW_OUT_DIR`, so a committed config works in any home directory.
- **The manifest keeps a config's name and SHA-256, never its contents.** The exact file used is
  copied to `config.used.json` in the results directory.
- **One config per comparison.** Track A and Track B read the same file so parity has a fixed point.

## Observation comes from AEH

Observation and instrumentation come from AEH. `main.py` builds an `aeh.handle.handle.Handle` and
every stage receives it, so there is no `flowgentic` dependency any more. Each worker is declared
with a required `key` that names its task from the call's data, never from the call order:

```python
@handle.worker(stage="fold", sub_stage="fold_oligomer", resource="gpu",
               key=lambda dock_index, list_index, pre: (f"dock{dock_index}", list_index))
async def task_fold(dock_index, list_index, pre): ...      # task t-fold_oligomer-dock1-3

@handle.worker(stage="export", sub_stage="export_af3_jobs", key=handle.once)   # called once per run
```

`stage` is the pipeline stage (`dock`), and `sub_stage` is the worker's name (`prescore`), which is
what task ids carry. A stage with one worker may repeat its name (`score_designs`).

A run writes `events/` (the parent's file and one `worker-<host>-<pid>.jsonl` per worker process).
`aeh.observe.state.rebuild.rebuild_tasks` turns them into tasks and attempts. `compute_stats.json`
is no longer written, and the old `metrics/` collector (which read it) is deleted.


## Campaigns: the same run, several times

`e2e/campaign.py` submits one parameter file (`params`) several times, one Slurm job per run, at
most `max_parallel` at once (each job is named `<name>-<lane>` with `--dependency=singleton`).
Specs live in `campaigns/specs/` (committed); everything a campaign makes lives in
`campaigns/<name>-<6 hex>/` (gitignored, a fresh name each time): `campaign.json`, `logs/`,
`runs/<job>_r0/` and `comparison.html`.

    PY=~/.venvs/cnio_usecase_v3/bin/python
    $PY e2e/campaign.py campaigns/specs/pilot-overhead.json

It posts a purple campaign embed to Discord when it submits, and queues one small CPU job (`-p
cpu`, `--dependency=afterany` on every run) that writes the comparison
(`python -m aeh.observe.reports.campaign`) and posts it. Nothing waits on the login node.
`observe: [true, false]` runs each repetition with observation on and off (the overhead pilot):
the job gets `CAGEFLOW_OBSERVE=0` in its environment, and its `config.used.json` records
`"observe": false`. Check `sbatch --test-only scripts/run_sbatch.sh` for who would be preempted first.
