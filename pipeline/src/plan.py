"""THE GRAPH. One row per stage: the function, the name its result is known by, and how wide
one call of it runs.

A stage's dependencies are its own parameters, named after the results they want, so they are
stated once in the stage file and read from there. ``run`` is one call over every dock, awaited
where it sits. ``item`` is one call per dock, chained with the other ``item`` stages, so a dock
reaches fold while another is still designing.

S is this table with every stage ``run``: serial, in the table's order, which is the order the
parity baseline was measured in. A is the table as written.

ADD A STAGE:     write stages/my_stage.py, import it, add one row. Its position is its position
                 in the run, and its parameters are what it waits for.
REMOVE A STAGE:  delete its row. Anything still naming its result is a KeyError on the first
                 local test, before the cluster is touched.
REORDER:         move the row.

``dock`` is not in the table: it runs before the run's dock files exist, and every stage here
reads those files, so pipeline.py runs it and opens the files around everything else.
"""

from __future__ import annotations

from dataclasses import replace

from aeh.plan import StageSpec

from stages.design import design
from stages.export import export
from stages.fold import fold
from stages.geometry import geometry
from stages.rosetta import rosetta
from stages.score_designs import score_designs
from stages.select import select

STAGES = (
    StageSpec(geometry, produces="geometries", scope="run"),
    StageSpec(select, produces="selected_indices", scope="run"),
    StageSpec(design, produces="designed_oligomers", scope="item"),
    StageSpec(score_designs, produces="scored_designs", scope="item"),
    StageSpec(rosetta, produces="rosetta_scores", scope="item"),
    StageSpec(fold, produces="fold_results", scope="item"),
    StageSpec(export, produces="manifest", scope="run"),
)

TABLES = {
    "S": tuple(replace(stage, scope="run") for stage in STAGES),
    "A": STAGES,
}
