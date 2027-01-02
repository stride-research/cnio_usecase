"""Fold stage: predicts structure with ColabFold for each selected designed sequence,
producing fold_results.

Line-for-line port of fold_oligomer()'s body (CageFlow.py:3375-3583). An earlier draft of
this file passed ProteinMPNN's raw "/"-joined multi-chain string straight to ColabFold --
exactly the documented production failure in her own docstring (run 9759319: "Invalid
character in the sequence: /", 3 minutes wasted fetching an MSA first).
_oligomer_chain_seq's one-chain extraction below is not optional.

No PYTHONPATH handling here on purpose: the earlier `os.environ.pop("PYTHONPATH",
None)` before the ColabFold subprocess calls was a workaround for `module load`
injecting PYTHONPATH, which silently fed a wrong MSA to the predictor. Both
tracks dropped `module load` for a self-contained venv (CLAUDE.md, 2026-10-20),
so PYTHONPATH is never set in the first place and the pop became a documented
no-op. Removed here rather than carried forward as dead code.
"""
from __future__ import annotations

import asyncio
import logging


async def fold(handle, docked_oligomers, geometries, designed_oligomers):
    import CageFlow
    import records

    config, out_dir = handle.config, handle.out_dir

    # =============================================================================== fold ===
    # Line-for-line port of fold_oligomer()'s body (CageFlow.py:3375-3583). An earlier draft
    # of this file passed ProteinMPNN's raw "/"-joined multi-chain string straight to
    # ColabFold -- exactly the documented production failure in her own docstring (run
    # 9759319: "Invalid character in the sequence: /", 3 minutes wasted fetching an MSA
    # first). _oligomer_chain_seq's one-chain extraction below is not optional.
    import native_gaps
    from helpers.pdb import chains_to_design

    fold_results: dict[int, dict] = {}
    if not config.get("fold_oligomers", False):
        logging.info("[fold] skipped (fold_oligomers is off)")
    elif not designed_oligomers:
        logging.info("[fold] skipped (nothing designed)")
    else:
        fold_selection = CageFlow.postredesign_selection.select(designed_oligomers, config)
        fold_unit = config.get("fold_unit", "cage")
        if fold_unit not in CageFlow.FOLD_UNITS:
            raise ValueError(f"config fold_unit={fold_unit!r} is not one of {CageFlow.FOLD_UNITS}")
        restore = native_gaps.gap_restorer(config)

        fold_pre: dict[tuple[int, int], dict] = {}
        dropped_by_fold: dict[tuple[int, int], int] = {}
        submitted_for_seq: dict[str, tuple[int, int]] = {}
        fold_duplicate_of: dict[tuple[int, int], tuple[int, int]] = {}
        fold_items: list[tuple[int, int]] = []
        for i, designs in designed_oligomers.items():
            docked_oligomer = docked_oligomers[i]
            if records.is_two_component([docked_oligomer]):
                continue
            native_pdb_text = docked_oligomer["copies"][0]
            n_chains = len(chains_to_design(native_pdb_text))
            if fold_unit == "cage":
                n_chains = len(chains_to_design(docked_oligomer["assembly_pdb"]))
                native_pdb_text = None
            for j in fold_selection.get(i, []):
                seq = CageFlow._oligomer_chain_seq(designs[j]["seq"], i, j)
                seq, n_dropped = native_gaps.foldable_sequence(seq, restore)
                if n_dropped:
                    dropped_by_fold[(i, j)] = n_dropped
                first = submitted_for_seq.get(seq)
                if first is not None:
                    fold_duplicate_of[(i, j)] = first
                    continue
                submitted_for_seq[seq] = (i, j)
                fold_pre[(i, j)] = {"seq": seq, "n_chains": n_chains, "native_pdb_text": native_pdb_text}
                fold_items.append((i, j))

        if dropped_by_fold:
            logging.info(f"[fold] {len(dropped_by_fold)} candidate(s) had unresolved positions with no "
                  f"residue to restore ({sorted(set(dropped_by_fold.values()))} per sequence) -- "
                  f"dropped from the sequence sent to the predictor. Harmless for a numbering "
                  f"skip; for a real unresolved loop set restore_native_gaps=true.")

        # DELIBERATELY NOT PORTED: her fold_mode=="array" branch (CageFlow.py:3497), which
        # bypasses the executor entirely and dispatches a SLURM job array, returning
        # immediately. That is a second, competing scheduler -- exactly what this file exists
        # to replace -- so it is refused rather than silently ignored.
        if config.get("fold_mode", "inline") == "array":
            raise NotImplementedError(
                "config fold_mode='array' is not supported under the AsyncFlow orchestrator: "
                "it dispatches its own SLURM job array, which would run a second scheduler "
                "alongside AsyncFlow. Use fold_mode='inline' (the default).")

        if not fold_items:
            logging.info("[fold] no foldable sequences (all docks two-component, or none selected)")
        else:
            logging.info(f"[fold] predicting {len(fold_items)} sequence(s) with ColabFold "
                  f"(unit={fold_unit}"
                  f"{f'; {len(fold_duplicate_of)} duplicate(s) reused, not refolded' if fold_duplicate_of else ''})")

            # One fold is two tasks: the MSA fetch (network-bound, cheap in memory) and the
            # prediction (GPU-bound). They were one task until 2026-12-14, when the medium
            # config ran 8 predictions at once on one GPU: ColabFold enables unified memory
            # (TF_FORCE_UNIFIED_MEMORY=1), so crowded predictions spill into host RAM, at
            # 13-14 GB each, and the job hit its 96 GiB limit (pilot 463c39, diagnosis job
            # 46071). Splitting lets every MSA fetch run at once while at most
            # fold_concurrency predictions do.
            def fold_dir(dock_index: int, list_index: int) -> str:
                return str(out_dir / f"dock_{dock_index}" / f"fold_seq_{list_index}")

            @handle.worker(stage="fold", sub_stage="fetch_msa", resource="cpu",
                     key=lambda dock_index, list_index, pre: (f"dock{dock_index}", list_index),
                     description="MSA fetch from the ColabFold server for one designed sequence")
            async def task_msa(dock_index: int, list_index: int, pre: dict) -> str | None:
                from CageFlow import _fetch_one_msa

                if config.get("fold_msa_mode", "mmseqs2_uniref_env") == "single_sequence":
                    return None
                msa_result = _fetch_one_msa(pre["seq"], pre["n_chains"],
                                            fold_dir(dock_index, list_index), config)
                if msa_result["ok"]:
                    return msa_result["a3m_path"]
                # Never swallow this again: it silently changes which MSA the
                # prediction is built on, which is a science difference, not a retry.
                # logging, not print: this runs inside a Dragon child, and _prepare()
                # (called by handle.worker's wrapper, before this body runs)
                # has already pointed this process's root logger at cageflow.log --
                # same file the parent and every other child write to, so this warning
                # is not only visible in sbatch.out.
                logging.warning(f"[fold] dock {dock_index} seq {list_index}: MSA prefetch "
                      f"failed ({msa_result['error']}); ColabFold will compute its own "
                      f"MSA inline. Results will not match a prefetched-MSA run.")
                return None

            @handle.worker(stage="fold", sub_stage="fold_oligomer", resource="gpu",
                     key=lambda dock_index, list_index, pre, a3m_path: (f"dock{dock_index}", list_index),
                     description="ColabFold structure prediction for one designed sequence")
            async def task_predict(dock_index: int, list_index: int, pre: dict, a3m_path: str | None):
                from CageFlow import _fold_one_sequence

                return dock_index, list_index, _fold_one_sequence(
                    pre["seq"], pre["n_chains"], pre["native_pdb_text"],
                    fold_dir(dock_index, list_index), config, a3m_path=a3m_path)

            # The gate lives here, in the parent: the task bodies run in separate Dragon
            # processes, where a semaphore would only see its own process. A prediction
            # waiting for a slot waits before task_predict is called, so the Handle creates
            # its task only once it has a slot: that wait shows as the gap between its
            # fetch_msa finishing and its fold_oligomer being created, not as queueing.
            # From the Handle, not built here: A calls this stage once per dock, so a local
            # semaphore would be one per dock and N docks would run N * fold_concurrency.
            predict_slots = handle.gate("fold_predict", config.get("fold_concurrency", 2))

            async def fold_one(dock_index: int, list_index: int, pre: dict):
                a3m_path = await task_msa(dock_index, list_index, pre)
                async with predict_slots:
                    return await task_predict(dock_index, list_index, pre, a3m_path)

            fold_task_results = await asyncio.gather(
                *(fold_one(i, j, fold_pre[(i, j)]) for i, j in fold_items))

            for dock_index, list_index, result in fold_task_results:
                fold_results.setdefault(dock_index, {})[list_index] = result
                if result["ok"]:
                    logging.info(f"[fold] dock {dock_index} seq {list_index}: rmsd={result['rmsd']} "
                          f"pLDDT={result['mean_plddt']} ipTM={result['iptm']}")
                else:
                    logging.warning(f"[fold] dock {dock_index} seq {list_index} FAILED: {result['error']}")

            # Fan each skipped duplicate's result back out from the copy that did run.
            for (i, j), first_key in fold_duplicate_of.items():
                first_result = fold_results.get(first_key[0], {}).get(first_key[1])
                if first_result is not None:
                    fold_results.setdefault(i, {})[j] = dict(first_result, reused_from=list(first_key))

            for i, per_seq in fold_results.items():
                ok = [r for r in per_seq.values() if r["ok"] and r["rmsd"] is not None]
                CageFlow.append_history(out_dir, records.dock_outcome(
                    i, docked_oligomers[i], geometries[i], status="folded",
                    design_summary={
                        "fold": {str(j): r for j, r in per_seq.items()},
                        "n_folded": len(per_seq),
                        "best_rmsd": min((r["rmsd"] for r in ok), default=None),
                        "best_iptm": max((r["iptm"] for r in per_seq.values()
                                          if r["ok"] and r["iptm"] is not None), default=None),
                        "fold_msa_mode": config.get("fold_msa_mode", "mmseqs2_uniref_env"),
                        "fold_model_type": config.get("fold_model_type", "alphafold2_multimer_v3"),
                    }))

    return fold_results
