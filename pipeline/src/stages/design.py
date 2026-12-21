"""Design stage: runs ProteinMPNN on each selected dock's interface and produces
designed_oligomers.
"""
from __future__ import annotations

import asyncio
import logging


async def design(handle, docked_oligomers, dock_files, geometries, selected_indices):
    import CageFlow
    import records

    config, out_dir = handle.config, handle.out_dir
    mpnn_dir = config.get("mpnn_dir", "ProteinMPNN")
    resource = "cpu" if config.get("mpnn_force_cpu") else "gpu"

    @handle.worker(stage="design", sub_stage="design_interface", resource=resource,
                   key=lambda dock_index, dock_file, geometry: (f"dock{dock_index}", 0),
                description="ProteinMPNN sequence design for one dock's interface")
    async def task_design(dock_index: int, dock_file: str, geometry: dict):
        import pickle
        from CageFlow import _design_one_interface
        import records as _records

        with open(dock_file, "rb") as f:
            docked_oligomer = pickle.load(f)

        residue_sets = _records.interface_residue_sets(geometry)
        dock_out_dir = out_dir / f"dock_{dock_index}"
        mpnn_force_cpu = config.get("mpnn_force_cpu", False)

        return dock_index, _design_one_interface(
            docked_oligomer, residue_sets, config, str(dock_out_dir), mpnn_dir,
            bias=config.get("bias"), force_cpu=mpnn_force_cpu,
        )

    design_tasks = [
        task_design(i, dock_files[i], geometries[i]) for i in selected_indices
    ]
    design_results = await asyncio.gather(*design_tasks)

    designed_oligomers: dict[int, list] = {}
    for dock_index, result in design_results:
        geometry = geometries[dock_index]
        if result["ok"]:
            designed_oligomers[dock_index] = result["designs"]
            summary_status, design_summary = "designed", CageFlow._summarize_design(result["designs"])
        else:
            summary_status, design_summary = "design_failed", None
        CageFlow.append_history(out_dir, records.dock_outcome(
            dock_index, docked_oligomers[dock_index], geometry, status=summary_status,
            design_summary=design_summary, error=result.get("error")))
    logging.info(f"[design] {len(designed_oligomers)}/{len(selected_indices)} dock(s) designed")

    return designed_oligomers
