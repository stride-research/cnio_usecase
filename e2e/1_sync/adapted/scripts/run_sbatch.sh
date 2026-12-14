#!/usr/bin/env bash
# Track B launch script. Sibling of ../original/run_sbatch.sh (Track A) -- same
# partition, same config content, so the two runs are the actual comparison.
# This is the handle-based restructure (see REPORT.md): the old PipelineState/
# fg.task-import version that used to live at this path is gone, replaced
# wholesale after parity was re-confirmed against it (job 24307/24309).
#SBATCH -A stride
#SBATCH -p stride-priority
#SBATCH --qos=stride-priority-qos
# A requeued job would rerun into a half-written run directory and leave stale Dragon
# pools behind. Fail instead, and resubmit by hand.
#SBATCH --no-requeue
# Folds peak near 15 GB each and several may run at once, plus Dragon's ~5 GB of /dev/shm
# pools (which count against this limit). Re-derive from sacct MaxRSS if concurrency changes.
#SBATCH --mem=96G
#SBATCH --gres=gpu:rtx6000bb:1
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=8
#SBATCH -c 8
#SBATCH -t 00:30:00
#SBATCH -J cf_adapted
# Relative, not absolute: SBATCH directives aren't shell-expanded, so $HOME/~ don't
# resolve here. Relies on sbatch being submitted from this directory (cwd).
#SBATCH -o sbatch.out
#SBATCH -e sbatch.err

set -euo pipefail

# Computed from cwd, not a hardcoded $HOME path: sbatch is always submitted from
# this directory (-o/-e below are relative to cwd at submission time, not shell-
# expanded), so this resolves correctly whether that cwd is Javier's permanent
# deployment clone (~/software/cnio_usecase/...) or a throwaway CI scratch clone
# (scripts/ci_run.sh's mktemp checkout) -- same script, no path rewriting needed.
FG_DIR="$(pwd)"
CONFIG="${1:-$FG_DIR/config/config.json}"

# Install locations. The defaults are Javier's deployment, which every run uses
# today, CI-triggered or his own. A shared read-only install can be passed in
# instead through CNIO_VENV and CNIO_SOFTWARE_DIR. main.py builds the CageFlow,
# ProteinBuilder, ProteinMPNN and localcolabfold paths from CNIO_SOFTWARE_DIR,
# so it and env_snapshot.txt (below) always look at the same checkouts.
# The release stack (Dragon's Batch backend) since 2026-12-13; ~/.venvs/cnio_usecase is the old V1
# venv (rhapsody-py 0.4.0), kept as a fallback: CNIO_VENV=$HOME/.venvs/cnio_usecase.
VENV="${CNIO_VENV:-$HOME/.venvs/cnio_usecase_v3}"
SOFTWARE_DIR="${CNIO_SOFTWARE_DIR:-$HOME/software}"
export CNIO_SOFTWARE_DIR="$SOFTWARE_DIR"

# One directory per job, so two runs can never overwrite each other's results or metrics.
# The restart count is part of the id so a requeued attempt (should one ever happen) never
# reuses its predecessor's directory. CI may still choose the directory via CNIO_CI_OUT.
RUN_ID="${SLURM_JOB_ID:-local}_r${SLURM_RESTART_COUNT:-0}"
export CAGEFLOW_RUN_ID="$RUN_ID"
# A campaign sets CAGEFLOW_RESULTS_ROOT to campaigns/<name>/runs, so its runs nest inside it.
OUT_DIR="${CNIO_CI_OUT:-${CAGEFLOW_RESULTS_ROOT:-$FG_DIR/results}/$RUN_ID}"

# Compute nodes (verified on fortran, 2026-11-28) have no /usr/bin/git, so env_snapshot.txt
# recorded every checkout as `not-a-git-checkout`. EESSI is mounted there, though: use its git.
# Appended to PATH, not prepended, so nothing in EESSI's compat layer shadows the venv's tools.
if ! command -v git >/dev/null 2>&1; then
    EESSI_GIT=$(ls -d /cvmfs/software.eessi.io/versions/*/compat/linux/x86_64/usr/bin/git 2>/dev/null | sort | tail -1)
    if [ -n "$EESSI_GIT" ]; then
        PATH="$PATH:$(dirname "$EESSI_GIT")"
    fi
fi

# Self-contained venv: no `module load`, so PYTHONPATH is never set. See
# context/current-implementation.md "UPDATE 2026-10-20" for why that matters.
# Unset anyway: if a submitting shell exported one, the compute node would inherit it.
unset PYTHONPATH
# shellcheck source=/dev/null
source "$VENV/bin/activate"
export PYTHONUNBUFFERED=1

# .env lives at the repo root -- pointed at explicitly rather than guessed, since this
# file is gitignored and never deployed by a plain git clone on its own. Missing file =
# no-op (Discord notifs just stay off).
#
# A CI run (CNIO_CI_OUT set) posts to Discord only through a file the caller names
# in CNIO_CI_ENV_FILE. It reads no other .env (the deployment's holds the webhook),
# and it drops a DISCORD_WEBHOOK_URL inherited from the submitting shell, which
# flowgentic would otherwise use. /dev/null rather than empty, because main.py
# falls back to the checkout's own .env when FLOWGENTIC_ENV_FILE is empty.
if [ -n "${CNIO_CI_OUT:-}" ]; then
    export FLOWGENTIC_ENV_FILE="${CNIO_CI_ENV_FILE:-/dev/null}"
    unset DISCORD_WEBHOOK_URL
else
    export FLOWGENTIC_ENV_FILE="$HOME/software/cnio_usecase/.env"
fi

# Dragon children must `import aeh` to deserialize their tasks (cloudpickle ships by
# reference), so it has to be on site-packages, not just sitting next to this script.
# Checked, not installed: two jobs installing into one venv at once race each other,
# and the editable build can fetch hatchling from PyPI on the compute node. -I so
# that neither PYTHONPATH nor the cwd can satisfy the import.
if ! import_err=$(python3 -I -c 'import aeh.handle.handle, dotenv' 2>&1); then
    import_err=${import_err##*$'\n'}  # the traceback's last line
    cat >&2 <<EOF
run_sbatch.sh: aeh.handle.handle and dotenv must import from $VENV
  $import_err
Install them once, from a login node, before submitting:
  source "$VENV/bin/activate"
  python3 -m pip install --no-deps -e "$SOFTWARE_DIR/adaptive-execution-harness" python-dotenv
EOF
    exit 1
fi

# env_snapshot.txt: what this run ran against, written before main.py starts so a
# crashed run has one too. One line per checkout: SHA, clean or dirty (tracked
# files only: sbatch.out/.err are untracked), repository root.
# safe.directory='*': a shared install belongs to another account, and git refuses
# to read such repositories otherwise. The run imports their code anyway.
# --no-optional-locks: git status writes nothing into the checkout.
checkout() {
    local name="$1" dir="$2" top sha state=clean
    local git=(git -c "safe.directory=*" --no-optional-locks -C "$dir")
    if [ ! -d "$dir" ]; then
        echo "checkout.$name=none missing $dir"
    elif ! top=$("${git[@]}" rev-parse --show-toplevel 2>/dev/null); then
        echo "checkout.$name=none not-a-git-checkout $dir"
    else
        sha=$("${git[@]}" rev-parse HEAD 2>/dev/null) || sha=none
        if [ -n "$("${git[@]}" status --porcelain --untracked-files=no 2>/dev/null)" ]; then
            state=dirty
        fi
        echo "checkout.$name=$sha $state $top"
    fi
}

write_env_snapshot() {
    local aeh_src
    # The adaptive-execution-harness the venv imports, from its editable install.
    aeh_src=$(python3 -I -c 'import importlib.util as u; print(u.find_spec("aeh").submodule_search_locations[0])' 2>/dev/null) \
        || aeh_src="$SOFTWARE_DIR/adaptive-execution-harness"
    echo "# Written by run_sbatch.sh before main.py starts."
    echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "host=$(hostname)"
    echo "user=$(id -un)"
    echo "slurm_job_id=${SLURM_JOB_ID:-none}"
    echo "run_id=$RUN_ID"
    echo "config=$CONFIG"
    echo "env_file=$FLOWGENTIC_ENV_FILE"
    echo "venv=$VENV"
    echo "python=$(python3 -c 'import platform, sys; print(platform.python_version(), sys.executable)')"
    echo "dragonhpc=$(python3 -c 'import importlib.metadata as m; print(m.version("dragonhpc"))' 2>/dev/null || echo none) $(command -v dragon || echo none)"
    checkout cnio_usecase "$FG_DIR"
    checkout aeh "$aeh_src"
    checkout CageFlow "$SOFTWARE_DIR/CageFlow"
    checkout ProteinBuilder "$SOFTWARE_DIR/ProteinBuilder"
    checkout ProteinMPNN "$SOFTWARE_DIR/ProteinMPNN"
    checkout localcolabfold "$SOFTWARE_DIR/localcolabfold_install/localcolabfold"
    echo
    echo "[pip freeze --all]"
    python3 -m pip freeze --all || echo "pip freeze failed, see sbatch.err"
}

mkdir -p "$OUT_DIR"

# Dragon's GPU telemetry loads libnvidia-ml through pynvml. The venv's Python is EESSI's, and its
# loader does not search the host's /usr/lib/x86_64-linux-gnu, so NVML was "not found", the
# collector silently reported no GPU, and the event log had no per_gpu samples (job 40956).
# Expose only that one library, through a private directory, rather than the whole host lib dir.
NVML_SO=/usr/lib/x86_64-linux-gnu/libnvidia-ml.so.1
if [ -e "$NVML_SO" ]; then
    mkdir -p "$OUT_DIR/.nvml"
    ln -sf "$NVML_SO" "$OUT_DIR/.nvml/libnvidia-ml.so.1"
    export LD_LIBRARY_PATH="$OUT_DIR/.nvml${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi

cp "$CONFIG" "$OUT_DIR/config.used.json"
write_env_snapshot > "$OUT_DIR/env_snapshot.txt"

# main.py reads this instead of computing its own out_dir, so this script is the
# single source of truth for where output lands. Without it, main.py's own
# HERE/"results" wins and the two silently diverge.
export CAGEFLOW_OUT_DIR="$OUT_DIR"

# -s (single-node services only), not -w slurm -t tcp: the latter stands up Dragon's full
# multi-node overlay even for a one-node job, and that overlay has hung here before. Nothing
# in this pipeline is multi-node.
#
# main.py lives under $FG_DIR/src -- stages/ and pipeline.py (the wiring, a
# sibling of main.py, not inside stages/) are its own siblings, so Python's own
# sys.path[0] (the script's own directory) is enough for `import stages` and
# `from pipeline import cageflow` to resolve.

# Dragon keeps its shared-memory pools in /dev/shm (RAM, not disk) and a killed or crashed
# run leaves them behind, holding memory on this node. Remove what this run created: files
# owned by this user and newer than the marker below, which is touched at job start. Never
# `dragon-cleanup`, which is not scoped to one run. The trap fires on failure and on the
# time limit too, not only on success.
# Assumes no other Dragon job of this user runs on the same node at the same time: the
# match is by owner and age, so it would also remove that job's pools.
START_MARK=$(mktemp)
cleanup_shm() {
    find /dev/shm -mindepth 1 -maxdepth 1 -user "$(id -un)" -newer "$START_MARK" \
        -exec rm -rf {} + 2>/dev/null || true
    # Dragon's dictionary orchestrator also drops small ddict_orc_* files into the job's
    # working directory and never removes them.
    find "$FG_DIR" -maxdepth 1 -type f -name 'ddict_orc_*' -newer "$START_MARK" -delete 2>/dev/null || true
    rm -f "$START_MARK"
}

# What Slurm allocated and bills for this job (AEH T22): Slurm's own text, written raw under
# $OUT_DIR/slurm/ and parsed later by the analysis (AEH T25). "start" records the job, node,
# partition and SLURM_* variables before the run; "end" records the script's exit time, the end of
# the provisioning window (scontrol's EndTime is the time limit, not the end). The capture never
# fails the job: anything it cannot record goes to slurm/errors.txt. `|| true` also covers aeh
# itself failing to import.
capture_slurm() {
    python3 -m aeh.observe.run.slurm capture "$OUT_DIR" --phase "$1" || true
}
# The run's cost profile (AEH T25): allocated, used and idle CPU and GPU, from slurm/ and events/,
# written to $OUT_DIR/cost_profile.json. After the end capture, which it reads. Never fails the job.
cost_profile() {
    python3 -m aeh.observe.measures.run.cost "$OUT_DIR" || true
}
# The run's report (AEH): report.html and report.json, with its validation verdict, then posted
# to Discord. The webhook comes from the same .env main.py reads (FLOWGENTIC_ENV_FILE; /dev/null
# in CI, so CI posts nothing unless its caller names a file). Never fails the job.
LOGOS="$FG_DIR/../../../assets"  # the organizations' logos, top right of every report
run_report() {
    python3 -m aeh.observe.reports.individual "$OUT_DIR" --discord --env-file "$FLOWGENTIC_ENV_FILE" \
        --logo "$LOGOS/ie_university.png" --logo "$LOGOS/cnio-stop-cancer.png" || true
}
# False only in the overhead pilot's observation-off runs (config "observe": false): they write no
# events, so there is nothing for the cost profile or the report to read.
observing() {
    case "${CAGEFLOW_OBSERVE:-}" in 0) return 1 ;; 1) return 0 ;; esac  # set by e2e/campaign.py
    python3 -c 'import json, sys; c = json.load(open(sys.argv[1])); sys.exit(0 if c.get("run", c).get("observe", True) else 1)' \
        "$OUT_DIR/config.used.json" 2>/dev/null
}
on_exit() {
    capture_slurm end
    if observing; then
        cost_profile
        run_report
    else
        echo "observe=false: no events, so no cost profile or report (wall_s.txt is the measurement)"
    fi
    cleanup_shm
}
trap on_exit EXIT

capture_slurm start
# Wall time of the pipeline in seconds with nanosecond digits: the overhead pilot compares on and
# off runs whose difference may be a second or two, so whole seconds are too coarse.
START_NS=$(date +%s%N)
dragon -s "$FG_DIR/src/main.py" "$CONFIG"
WALL_NS=$(( $(date +%s%N) - START_NS ))
WALL=$(printf "%d.%09d" $(( WALL_NS / 1000000000 )) $(( WALL_NS % 1000000000 )))
echo "wall_s=$WALL"
echo "$WALL" > "$OUT_DIR/wall_s.txt"
