"""THE WIRING. Sibling of main.py, not a stage itself -- the seam between Laura's science
(stages/) and Javier's orchestration (main.py).

The pipeline itself is the table in plan.py, which AEH's executor runs. What is left here is
what the table cannot say, all of it specific to this use case: ``dock`` runs first and alone,
because the run's dock files are written from its result and every later stage reads them as
paths; the files are opened around everything else and removed when the block exits, on success,
crash, or nothing selected. Plus the Discord pings and the early exit when nothing is selected.

ADD / REMOVE / REORDER A STAGE: all three are edits to plan.py, not to this file, and nothing in
stages/ changes for any of them. Laura is free to edit plan.py for exactly those reasons; Javier
reviews the PR, since the table is also where the Coordinator's decisions will land.

Two things make the per-dock calls of configuration A safe, and both are easy to undo by
accident: fold's prediction cap comes from ``handle.gate``, not a semaphore built in the stage
body, which would be one per dock; and score_designs takes a ``scope``, because ``handle.once``
would claim one task id per run and the second dock would abort the run.
"""

from __future__ import annotations

import time

from aeh.observe.notify import discord
from aeh.plan import StageSpec, execute

from plan import TABLES
from stages.dock import dock
from utils.dock_files import dock_files_for_run

CONFIGURATIONS = tuple(TABLES)


async def cageflow(handle, configuration: str = "S") -> None:
    """Dock, filter, design, score, fold, export, in configuration S (serial) or A (per dock).

    Args:
        handle: The run's Handle.
        configuration: ``S`` or ``A`` (see the module docstring).

    Returns nothing: main.py builds its post-run summary from the output files (history.jsonl,
    compute_stats.json), not from a return value here -- see main.py's module docstring for why
    a typed "run result" was tried and dropped.
    """
    t0 = time.monotonic()

    def elapsed() -> str:
        """mm:ss since this pipeline started, so the Discord messages stay consistent."""
        m, s = divmod(int(time.monotonic() - t0), 60)
        return f"{m:02d}:{s:02d}"

    def announce(stage: StageSpec, scope: str) -> None:
        """Ping Discord as the executor launches a stage.

        Args:
            stage: The stage being launched.
            scope: ``all``, or the dock it is launched for.
        """
        where = "" if scope == "all" else f" for {scope}"
        discord.notify(f"▶️ {stage.name}{where} — starting (t+`{elapsed()}`)")

    discord.notify(f"▶️ dock — starting (t+`{elapsed()}`)")
    docked = await handle.run(dock)

    with dock_files_for_run(docked, handle.out_dir) as dock_files:
        context = await execute(
            handle,
            TABLES[configuration],
            {"docked_oligomers": docked, "dock_files": dock_files},
            items_from="selected_indices",
            item_scope=lambda i: f"dock{i}",
            notify=announce,
        )

        if not context["selected_indices"]:
            print("Nothing selected -- nothing downstream to run.")
