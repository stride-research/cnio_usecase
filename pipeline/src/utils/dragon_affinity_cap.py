"""Size Dragon's Batch worker pools from the CPUs the Slurm job holds, not the node's.

dragonhpc 0.14.x sizes each Batch pool as ``Node.num_cpus // 2``, and ``Node.num_cpus`` is the
node's ``os.cpu_count()`` (512 on these nodes), not the job's slice: a 16-CPU job got about 280
Dragon processes on 16 CPUs and ran about 100 times slower (radical-cybertools/rhapsody#95).
``Node.cpus`` is the affinity Dragon's Local Services actually got, so ``num_cpus`` is capped to
it. Import this before creating ``DragonExecutionBackend``; it changes nothing else. ``set_workers(n)``
also sizes the pool to ``n`` workers (the config's ``batch_workers``): Batch makes
``num_cpus // 2`` workers, so ``num_cpus`` is reported as ``2 * n``, never above the job's CPUs.
Fewer workers matter because an idle pool busy-waits: 32 idle workers kept 21.8 cores busy in
diagnostic job 45546. The size is fixed when the backend is created, so it is a per-run setting.

Taken verbatim from Matteo's guide "AsyncFlow + RHAPSODY + Dragon on rust" (Scripts tab,
2026-10-24), where it was verified on rust (jobs 24655, 24634, 24647).
"""

from __future__ import annotations

from dragon.native.machine import Node

_num_cpus = Node.num_cpus
_workers: int | None = None


def set_workers(workers: int | None) -> None:
    """Size the Batch pool to ``workers`` (None: one per two allowed CPUs, Dragon's rule).

    Args:
        workers: Pool size, from the config's ``batch_workers``; call before the backend exists.

    Raises:
        ValueError: If ``workers`` is not a positive integer.
    """
    global _workers
    if workers is not None and (not isinstance(workers, int) or workers < 1):
        raise ValueError(f"batch_workers must be a positive integer, got {workers!r}")
    _workers = workers


def _allowed_cpus(node):
    allowed = min(_num_cpus.fget(node), len(node.cpus) or _num_cpus.fget(node))
    return allowed if _workers is None else min(allowed, 2 * _workers)


Node.num_cpus = property(_allowed_cpus)
