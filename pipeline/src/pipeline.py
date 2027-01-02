"""THE WIRING. Sibling of main.py, not a stage itself: the seam between Laura's science
(stages/) and Javier's orchestration (main.py).

Each stage waits for the futures passed to it as positional arguments. S awaits every stage over
every selected dock, in order. A gives each selected dock its own chain, not awaited between
calls, so one dock's rosetta runs beside its fold and beside the other docks' designs.

Two things make A's per-dock calls safe: fold's prediction cap comes from ``handle.gate``, so it
is one cap for the run, not one per dock; and score_designs takes a ``scope``, because
``handle.once`` would claim one task id per run and the second dock would abort the run.
"""

from __future__ import annotations

import asyncio
import time

from aeh.observe.notify import discord

from stages.design import design
from stages.dock import dock
from stages.export import export
from stages.fold import fold
from stages.geometry import geometry
from stages.rosetta import rosetta
from stages.score_designs import score_designs
from stages.select import select
from utils.dock_files import dock_files_for_run

CONFIGURATIONS = ("S", "A")


async def cageflow(handle, configuration: str = "S") -> None:
    """Dock, filter, design, score, fold, export, in configuration S (serial) or A (per dock).

    Args:
        handle: The run's Handle.
        configuration: ``S`` or ``A`` (see the module docstring).
    """
    t0 = time.monotonic()

    def elapsed() -> str:
        """mm:ss since this pipeline started, so the Discord messages stay consistent."""
        m, s = divmod(int(time.monotonic() - t0), 60)
        return f"{m:02d}:{s:02d}"

    discord.notify(f"▶️ dock — starting (t+`{elapsed()}`)")
    docked = await handle.run(dock)

    with dock_files_for_run(docked, handle.out_dir) as dock_files:
        discord.notify(f"▶️ geometry — starting (t+`{elapsed()}`)")
        geometries = await handle.run(geometry, docked, dock_files)

        discord.notify(f"▶️ select — starting (t+`{elapsed()}`)")
        selected = await handle.run(select, dock_files, geometries)
        if not selected:
            print("Nothing selected -- nothing downstream to run.")
            return

        if configuration == "S":
            discord.notify(f"▶️ design — starting (t+`{elapsed()}`)")
            designed = await handle.run(design, docked, dock_files, geometries, selected)
            discord.notify(f"▶️ score_designs — starting (t+`{elapsed()}`)")
            scored = await handle.run(score_designs, dock_files, geometries, designed)
            discord.notify(f"▶️ rosetta — starting (t+`{elapsed()}`)")
            scores = await handle.run(rosetta, docked, dock_files, geometries, designed, scored)
            discord.notify(f"▶️ fold — starting (t+`{elapsed()}`)")
            await handle.run(fold, docked, geometries, designed)
        else:

            async def chain(i: int) -> tuple[dict, dict, dict]:
                scope = f"dock{i}"
                discord.notify(f"▶️ design → fold for {scope} — starting (t+`{elapsed()}`)")
                designed = handle.run(design, docked, dock_files, geometries, [i], scope=scope)
                scored = handle.run(
                    score_designs, dock_files, geometries, designed, scope, scope=scope)
                scores = handle.run(
                    rosetta, docked, dock_files, geometries, designed, scored, scope=scope)
                folded = handle.run(fold, docked, geometries, designed, scope=scope)
                return await designed, await scores, await folded

            designed, scores = {}, {}
            for dock_designs, dock_scores, _ in await asyncio.gather(*map(chain, selected)):
                designed.update(dock_designs)
                scores.update(dock_scores)

        discord.notify(f"▶️ export — starting (t+`{elapsed()}`)")
        await handle.run(export, dock_files, designed, scores)
