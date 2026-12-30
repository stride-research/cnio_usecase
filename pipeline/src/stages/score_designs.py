"""Score-designs stage: CageFlow's own per-dock design summary/ranking, called directly.

A dispatched task receiving dock file paths (see dock_files.py), for the same reason as
select.py.
"""
from __future__ import annotations


async def score_designs(handle, dock_files, geometries, designed_oligomers, scope="all"):
    """Summarize and rank one run's, or one dock's, designs.

    Args:
        handle: The run's Handle.
        dock_files: One pickle path per dock (utils/dock_files.py).
        geometries: Every dock's geometry.
        designed_oligomers: Designs by dock index; one key when called per dock.
        scope: ``all`` when one call covers the run, ``dock<i>`` when A calls this per dock.
            It names the task, which has to be unique in a run, so ``handle.once`` cannot be
            used here. The executor supplies it.
    """
    config, out_dir = handle.config, handle.out_dir

    @handle.worker(stage="score_designs", sub_stage="score_designs",
                   key=lambda dock_files, geometries: (scope, 0),
                   description="Per-dock design summary/ranking")
    async def task_score_designs(dock_files: list[str], geometries: list[dict]):
        import pickle
        import CageFlow as _cf

        docked_oligomers = []
        for path in dock_files:
            with open(path, "rb") as f:
                docked_oligomers.append(pickle.load(f))
        return _cf.score_designs(
            designed_oligomers, docked_oligomers, geometries, config, str(out_dir))

    scored_designs = await task_score_designs(dock_files, geometries)

    return scored_designs
