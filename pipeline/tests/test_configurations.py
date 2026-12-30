"""Tests for the two configurations of the stage table: S runs every stage once, in the table's
order; A gives each selected dock its own design -> score_designs -> rosetta chain beside its own
fold, and still respects every data dependency.

A fake Handle stands in for AsyncFlow: ``run`` returns an asyncio task that first awaits the
futures among its arguments (as AsyncFlow resolves top-level future arguments), then "runs" the
stage for a fixed time and returns a canned result of the shape the real one returns. The stage
functions themselves are never called, so no CageFlow is needed; what is under test is plan.py's
table and how AEH's executor runs it. The executor reads each call's arguments off the real
signatures, so a renamed stage parameter fails here.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import pipeline  # noqa: E402
from plan import STAGES  # noqa: E402

# Seconds each stage "runs" (scaled down): rosetta and fold are the long ones, as on the cluster.
DURATION = {"dock": 0.01, "geometry": 0.01, "select": 0.01, "score_designs": 0.01,
            "rosetta": 0.05, "fold": 0.10, "export": 0.01}
# The docks the fake select keeps, and so the chains A runs.
DOCKS = (0, 1)
# Seconds each dock's design "runs". They differ, as measured (95, 104, 122 s for run 48052's
# four docks): that spread is what per-dock chains convert into overlap, so a fake where every
# dock designs in the same time could not show the effect at all.
DESIGN = {0: 0.02, 1: 0.08}
# What each stage returns, given its resolved arguments: the shape the real stage returns, since
# the executor and the stages downstream both depend on it.
RESULTS = {
    "dock": lambda values: [{"copies": ["PDB"]} for _ in DOCKS],
    "geometry": lambda values: [{"passed": True} for _ in values[0]],
    "select": lambda values: list(DOCKS),
    "design": lambda values: {i: ["SEQ"] for i in values[3]},
    "score_designs": lambda values: {i: {} for i in values[2]},
    "rosetta": lambda values: {i: {"group_ddg": 0.0} for i in values[3]},
    "fold": lambda values: {i: {} for i in values[2]},
    "export": lambda values: [],
}


class FakeHandle:
    """Records when each (stage, scope) call started and ended, on the event loop's clock."""

    def __init__(self, out_dir: Path) -> None:
        self.out_dir = out_dir
        self.config: dict = {}
        self.spans: dict[tuple[str, str], tuple[float, float]] = {}

    def run(self, stage, *deps, scope="all"):
        async def go():
            values = [await d if isinstance(d, asyncio.Future) else d for d in deps]
            name = stage.__name__
            loop = asyncio.get_running_loop()
            start = loop.time()
            if name == "design":
                # S designs every dock in one call, which fans out inside the stage, so it costs
                # the slowest dock; A designs one dock per call, so it costs that dock.
                await asyncio.sleep(max(DESIGN[i] for i in values[3]))
            else:
                await asyncio.sleep(DURATION[name])
            self.spans[(name, scope)] = (start, loop.time())
            return RESULTS[name](values)

        return asyncio.ensure_future(go())

    def stage_spans(self) -> dict[str, tuple[float, float]]:
        """Each stage's first start and last end, the way the report aggregates them."""
        spans: dict[str, tuple[float, float]] = {}
        for (name, _), (begin, end) in self.spans.items():
            first, last = spans.get(name, (begin, end))
            spans[name] = (min(first, begin), max(last, end))
        return spans


@pytest.fixture(autouse=True)
def quiet(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pipeline.discord, "notify", lambda text: None)


def run(configuration: str, tmp_path: Path) -> FakeHandle:
    handle = FakeHandle(tmp_path)
    asyncio.run(pipeline.cageflow(handle, configuration))
    return handle


def needs() -> dict[str, set[str]]:
    """What each stage reads, derived from the table's own signatures, not a copy of the graph."""
    from inspect import signature

    stage_of = {stage.produces: stage.name for stage in STAGES} | {"docked_oligomers": "dock"}
    produced = {"dock"}
    reads = {}
    for stage in STAGES:
        params = list(signature(stage.fn).parameters)[1:]
        reads[stage.name] = {stage_of[p] for p in params if p in stage_of} & produced
        produced.add(stage.name)
    return reads


@pytest.mark.parametrize("configuration", ["S", "A"])
def test_every_stage_runs_after_everything_it_needs(configuration: str, tmp_path: Path) -> None:
    """No call starts before the stages it reads have finished, in its own dock's chain.

    In A the per-stage spans overlap on purpose, so the dependency is checked per scope: a
    dock's rosetta waits for that dock's design, not for every dock's.
    """
    spans = run(configuration, tmp_path).spans
    assert {name for name, _ in spans} == set(DURATION) | {"design"}
    for (stage, scope), (begin, _) in spans.items():
        for need in needs().get(stage, ()):
            ends = [end for (other, s), (_, end) in spans.items()
                    if other == need and (scope == "all" or s in (scope, "all"))]
            assert max(ends) <= begin, f"{stage}/{scope} started before {need} ended"


def test_s_runs_one_stage_at_a_time_in_table_order(tmp_path: Path) -> None:
    handle = run("S", tmp_path)
    assert [name for name, _ in handle.spans] == ["dock"] + [s.name for s in STAGES]
    spans = list(handle.spans.values())
    assert all(a[1] <= b[0] for a, b in zip(spans, spans[1:]))


def test_a_runs_fold_beside_rosetta_and_finishes_sooner(tmp_path: Path) -> None:
    s, a = run("S", tmp_path).stage_spans(), run("A", tmp_path).stage_spans()
    assert a["fold"][0] < a["rosetta"][1] and a["rosetta"][0] < a["fold"][1]  # they overlap
    total = lambda spans: (max(e for _, e in spans.values())
                           - min(b for b, _ in spans.values()))
    assert total(a) < total(s)


def test_a_runs_one_chain_per_dock(tmp_path: Path) -> None:
    spans = run("A", tmp_path).spans
    for stage in (s.name for s in STAGES if s.scope == "item"):
        assert {scope for name, scope in spans if name == stage} == {f"dock{i}" for i in DOCKS}
    for stage in ("dock", "geometry", "select", "export"):
        assert (stage, "all") in spans  # the barriers still cover the whole run


def test_a_overlaps_one_docks_fold_with_another_docks_design(tmp_path: Path) -> None:
    spans = run("A", tmp_path).spans
    first_fold = min(begin for (name, _), (begin, _) in spans.items() if name == "fold")
    last_design = max(end for (name, _), (_, end) in spans.items() if name == "design")
    assert first_fold < last_design, "a dock's fold waited for every dock's design"


def test_both_configurations_run_the_same_stages(tmp_path: Path) -> None:
    assert set(run("S", tmp_path).stage_spans()) == set(run("A", tmp_path).stage_spans())


def test_nothing_downstream_runs_when_nothing_is_selected(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setitem(RESULTS, "select", lambda values: [])
    for configuration in ("S", "A"):
        handle = run(configuration, tmp_path)
        assert set(handle.stage_spans()) == {"dock", "geometry", "select"}
