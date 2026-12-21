"""Tests for the two configurations of pipeline.py: S runs stages one after another; A overlaps
fold with score_designs, rosetta and export, and still respects every data dependency.

A fake Handle stands in for AsyncFlow: ``run`` returns an asyncio task that first awaits the
futures among its arguments (as AsyncFlow resolves top-level future arguments), then "runs" the
stage for a fixed time. The stage functions themselves are never called, so no CageFlow is needed.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import pipeline  # noqa: E402

# Seconds each stage "runs" (scaled down): fold is the long one, as on the cluster.
DURATION = {"dock": 0.01, "geometry": 0.01, "select": 0.01, "design": 0.02,
            "score_designs": 0.01, "rosetta": 0.05, "fold": 0.10, "export": 0.01}
# What each stage needs, from pipeline.py's arguments.
NEEDS = {"geometry": {"dock"}, "select": {"geometry"}, "design": {"select"},
         "score_designs": {"design"}, "rosetta": {"design", "score_designs"},
         "fold": {"design"}, "export": {"design", "rosetta"}}


class FakeHandle:
    """Records when each stage started and ended, on the event loop's clock."""

    def __init__(self, out_dir: Path) -> None:
        self.out_dir = out_dir
        self.spans: dict[str, tuple[float, float]] = {}

    def run(self, stage, *deps):
        async def go():
            values = [await d if isinstance(d, asyncio.Future) else d for d in deps]
            name = stage.__name__
            loop = asyncio.get_running_loop()
            start = loop.time()
            await asyncio.sleep(DURATION[name])
            self.spans[name] = (start, loop.time())
            return {"dock": [{"copies": ["PDB"]}, {"copies": ["PDB"]}],
                    "select": [0, 1]}.get(name, {name: values and len(values)})
        return asyncio.ensure_future(go())


@pytest.fixture(autouse=True)
def quiet(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pipeline.discord, "notify", lambda text: None)


def run(configuration: str, tmp_path: Path) -> dict[str, tuple[float, float]]:
    handle = FakeHandle(tmp_path)
    asyncio.run(pipeline.cageflow(handle, configuration))
    return handle.spans


@pytest.mark.parametrize("configuration", ["S", "A"])
def test_every_stage_runs_after_everything_it_needs(configuration: str, tmp_path: Path) -> None:
    spans = run(configuration, tmp_path)
    assert set(spans) == set(DURATION)
    for stage, needs in NEEDS.items():
        for need in needs:
            assert spans[need][1] <= spans[stage][0], f"{stage} started before {need} ended"


def test_s_runs_one_stage_at_a_time_in_pipeline_order(tmp_path: Path) -> None:
    spans = run("S", tmp_path)
    order = sorted(spans, key=lambda s: spans[s][0])
    assert order == ["dock", "geometry", "select", "design", "score_designs", "rosetta",
                     "fold", "export"]
    assert all(spans[a][1] <= spans[b][0] for a, b in zip(order, order[1:]))


def test_a_runs_fold_beside_rosetta_and_finishes_sooner(tmp_path: Path) -> None:
    s, a = run("S", tmp_path), run("A", tmp_path)
    assert a["fold"][0] < a["rosetta"][1] and a["rosetta"][0] < a["fold"][1]  # they overlap
    assert a["export"][1] < a["fold"][1]  # export no longer waits for fold
    total = lambda spans: max(e for _, e in spans.values()) - min(b for b, _ in spans.values())
    assert total(a) < total(s)


def test_a_stops_after_select_when_nothing_is_selected(tmp_path: Path, monkeypatch) -> None:
    handle = FakeHandle(tmp_path)
    original = handle.run

    def run_selecting_nothing(stage, *deps):
        if stage.__name__ != "select":
            return original(stage, *deps)
        async def nothing():
            return []
        return asyncio.ensure_future(nothing())

    handle.run = run_selecting_nothing
    asyncio.run(pipeline.cageflow(handle, "A"))
    assert set(handle.spans) == {"dock", "geometry"}  # design and later never launched
