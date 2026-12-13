"""Size Dragon's Batch worker pools from the CPUs the Slurm job holds, not the node's.

dragonhpc 0.14.x sizes each Batch pool as ``Node.num_cpus // 2``, and ``Node.num_cpus`` is the
node's ``os.cpu_count()`` (512 on these nodes), not the job's slice: a 16-CPU job got about 280
Dragon processes on 16 CPUs and ran about 100 times slower (radical-cybertools/rhapsody#95).
``Node.cpus`` is the affinity Dragon's Local Services actually got, so ``num_cpus`` is capped to
it. Import this before creating ``DragonExecutionBackend``; it changes nothing else.

Taken verbatim from Matteo's guide "AsyncFlow + RHAPSODY + Dragon on rust" (Scripts tab,
2026-10-24), where it was verified on rust (jobs 24655, 24634, 24647).
"""

from dragon.native.machine import Node

_num_cpus = Node.num_cpus


def _allowed_cpus(node):
    return min(_num_cpus.fget(node), len(node.cpus) or _num_cpus.fget(node))


Node.num_cpus = property(_allowed_cpus)
