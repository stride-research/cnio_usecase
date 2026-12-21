"""THE WIRING. Sibling of main.py, not a stage itself -- this is the seam
between Laura's science (stages/) and Javier's orchestration (main.py), so it
gets its own file rather than living inside either directory.

This is the whole pipeline: one line per stage, naming what it is given.
AsyncFlow does not need to be told the order -- every stage is a registered
block, and `handle.run` returns its future immediately. Here, PHASE 1, every
future is awaited on the spot, so execution is serial and in the same order
`adapted/src/main.py` runs today. That is deliberate: it is what makes the
parity check against Track A exact (confirmed: job 24307's group_ddG matches
the established baseline, -56.293125 / 1132.880384, at full float precision).

ADD A STAGE:     write stages/my_stage.py, import it, add one line below.
REMOVE A STAGE:  delete its line. Anything still using its variable is a
                 NameError, immediately, before the cluster is touched.
REORDER:         move the arguments. The order follows the data.

Nothing in stages/ changes for any of those. Laura is free to edit this file
for exactly those three reasons; Javier reviews the PR, since the shape is
also where phase-2 fan-out and phase-3 decision gates will be inserted.

PER-STAGE DISCORD NOTIFICATIONS live here, not in main.py or in any stage, and
not generically inside PipelineHandle either -- deliberately. This is today's
adapted/src/main.py's eight hand-written `discord.notify(...)` calls,
unchanged in wording, moved to the one place that now actually knows the stage
order. A new stage announces itself by being given a line here; nothing can
forget to wire it up because there is nowhere else the order is expressed.

CONFIGURATIONS. S awaits every stage on the spot: serial, in pipeline order. A (fixed
asynchronous execution, the proposal's second configuration) runs the same stages with the same
inputs, but after `select` it passes futures instead of values, so AsyncFlow resolves the
dependencies and overlaps what is scientifically independent:

    dock -> geometry -> select -> design -+-> score_designs -> rosetta -> export
                                          +-> fold          (nothing downstream reads fold)

Nothing in stages/ differs between them. dock, geometry and select stay awaited in A: the dock
files need the docks' values, and `select` ranks every dock together and may select nothing, so
it is a real barrier. AsyncFlow tracks a future only when it is passed directly as an argument,
never inside a list or dict. In A the per-stage Discord pings after `select` would fire when the
graph is launched, not when each stage starts, so A posts one ping for the launch instead.
"""

from __future__ import annotations

import asyncio
import logging
import pickle
import time

from aeh.observe.notify import discord

from utils.dock_files import dock_files_for_run
from stages.design import design
from stages.dock import dock
from stages.export import export
from stages.fold import fold
from stages.geometry import geometry
from stages.rosetta import rosetta
from stages.score_designs import score_designs
from stages.select import select


CONFIGURATIONS = ("S", "A")


async def cageflow(handle, configuration: str = "S") -> None:
    """Dock, filter, design, score, fold, export, in configuration S (serial) or A (graph).

    Args:
        handle: The run's Handle.
        configuration: ``S`` or ``A`` (see the module docstring).

    Returns nothing: main.py builds its post-run summary from the output
    files (history.jsonl, compute_stats.json), not from a return value here --
    see main.py's module docstring for why a typed "run result" was tried and
    dropped.
    """
    t0 = time.monotonic()

    def elapsed() -> str:
        """mm:ss since this pipeline started -- the same clock every stage
        ping reads from, so the sequence of Discord messages stays internally
        consistent with itself.
        """
        m, s = divmod(int(time.monotonic() - t0), 60)
        return f"{m:02d}:{s:02d}"

    discord.notify(f"▶️ dock — starting (t+`{elapsed()}`)")
    docked = await handle.run(dock)

    # Every dock is written to disk once, here, right after the dock stage, and handed to
    # every task that needs one as a path; the files are removed when this block exits
    # (success, crash, or nothing selected).
    # Everything below must be awaited before the block ends, or a task would lose its dock
    # file mid-run: S awaits each stage, A gathers its last two futures.
    with dock_files_for_run(docked, handle.out_dir) as dock_files:
        discord.notify(
            f"▶️ geometry — starting (t+`{elapsed()}`), {len(docked)} dock(s) docked")
        geoms = await handle.run(geometry, docked, dock_files)

        logging.info(f"[dock_files] geometries pickle: {len(pickle.dumps(geoms))} B")
        discord.notify(f"▶️ select — starting (t+`{elapsed()}`)")
        selected = await handle.run(select, dock_files, geoms)

        if not selected:
            # Same early exit as today's main.py: nothing downstream to run. Just
            # stop here -- main.py's wrap-up reads history.jsonl/compute_stats.json
            # regardless of how far the pipeline got, so the funnel it reports
            # (docks docked, 0 selected, 0 of everything after) is already correct
            # with no special-casing needed on its side.
            print("Nothing selected -- nothing downstream to run.")
            return

        if configuration == "A":
            discord.notify(
                f"▶️ design, then score_designs → rosetta → export beside fold — launched as a "
                f"graph (t+`{elapsed()}`), {len(selected)} dock(s) selected")
            designed_f = handle.run(design, docked, dock_files, geoms, selected)
            scored_f = handle.run(score_designs, dock_files, geoms, designed_f)
            scores_f = handle.run(rosetta, docked, dock_files, geoms, designed_f, scored_f)
            folded_f = handle.run(fold, docked, geoms, designed_f)
            exported_f = handle.run(export, dock_files, designed_f, scores_f)
            # Awaited inside the dock-files block, so the files outlive every task that reads them.
            await asyncio.gather(folded_f, exported_f)
            return

        discord.notify(
            f"▶️ design — starting (t+`{elapsed()}`), {len(selected)} dock(s) selected")
        designed = await handle.run(design, docked, dock_files, geoms, selected)

        discord.notify(f"▶️ score_designs — starting (t+`{elapsed()}`)")
        scored = await handle.run(score_designs, dock_files, geoms, designed)

        discord.notify(f"▶️ rosetta — starting (t+`{elapsed()}`)")
        scores = await handle.run(rosetta, docked, dock_files, geoms, designed, scored)

        discord.notify(f"▶️ fold — starting (t+`{elapsed()}`)")
        await handle.run(fold, docked, geoms, designed)

        discord.notify(f"▶️ export_af3 — starting (t+`{elapsed()}`)")
        await handle.run(export, dock_files, designed, scores)
