#!/usr/bin/env python3
"""Self-contained F1 PgDog replication-pool & MAINTENANCE ON model (PR #2/#3 invariants).

Zero network calls, zero real GCP.
"""
from __future__ import annotations

import hashlib
import json
import os
import pathlib
import time

REGIME_ID = "01a2a200-0000-7302-8102-00d060030102"


def eval_scenario(inp: dict[str, object]) -> dict[str, object]:
    configured_min = int(inp.get("configured_min_pool_size", 0))
    effective_min = 0 if not inp.get("bug_keep_min_pool_size", False) else configured_min
    idle_walsenders = effective_min
    maintenance_on = bool(inp.get("maintenance_on", False))
    streaming = bool(inp.get("streaming_copy_both", False))
    abandoned_wal = bool(inp.get("abandoned_wal_stream", False))
    ran_recovery_on_checkin = bool(inp.get("bug_run_recovery_on_abandoned_wal", False)) and abandoned_wal

    forwarded_feedback = 0
    held_new_cmds = 0
    bypassed_new_cmds = 0
    epipe_relayed_code = str(inp.get("walsender_fatal_code", ""))

    for cmd in list(inp.get("commands") or []):
        ctype = str(cmd.get("type", ""))
        if ctype == "copy_data_feedback":
            if streaming:
                if cmd.get("bug_park_copydata", False):
                    held_new_cmds += 1
                else:
                    forwarded_feedback += 1
            elif maintenance_on:
                held_new_cmds += 1
        elif ctype == "new_replication_command":
            if maintenance_on:
                if cmd.get("bug_bypass_maintenance", False):
                    bypassed_new_cmds += 1
                else:
                    held_new_cmds += 1

    if inp.get("simulate_walsender_epipe", False):
        if inp.get("bug_return_broken_pipe", False):
            epipe_relayed_code = "58000"
        else:
            epipe_relayed_code = "57P01"

    failures: list[str] = []
    if effective_min != 0 or idle_walsenders > 0:
        failures.append("idle_walsender_retained")
    if ran_recovery_on_checkin:
        failures.append("recovery_run_on_abandoned_wal")
    if streaming and any(str(c.get("type")) == "copy_data_feedback" for c in (inp.get("commands") or [])) and forwarded_feedback == 0:
        failures.append("replication_feedback_stalled")
    if bypassed_new_cmds > 0:
        failures.append("new_cmd_bypassed_maintenance")
    if inp.get("simulate_walsender_epipe", False) and epipe_relayed_code != "57P01":
        failures.append("walsender_fatal_masked_by_epipe")

    return {
        "failures": sorted(set(failures)),
        "effective_min_pool_size": effective_min,
        "idle_walsenders": idle_walsenders,
        "forwarded_feedback": forwarded_feedback,
        "held_new_cmds": held_new_cmds,
        "epipe_relayed_code": epipe_relayed_code,
    }


NOMINAL_INPUT: dict[str, object] = {
    "configured_min_pool_size": 2,
    "maintenance_on": True,
    "streaming_copy_both": True,
    "abandoned_wal_stream": True,
    "commands": [
        {"type": "copy_data_feedback", "bytes": 34},
    ],
    "simulate_walsender_epipe": True,
}


def case_digest(raw: bytes) -> str:
    return "sha256:" + hashlib.sha256(raw.replace(b"\r\n", b"\n")).hexdigest()


def write_verdict(out_dir: pathlib.Path, payload: dict[str, object]) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "verdict.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


def run_visible_case(out_dir: pathlib.Path, case_path: pathlib.Path) -> None:
    t0 = time.monotonic_ns()
    raw = case_path.read_bytes()
    doc = json.loads(raw.decode("utf-8"))
    case_id = str(doc.get("case_id", case_path.stem))
    res = eval_scenario(dict(doc["inputs"]))
    fails = list(res["failures"])
    passed = len(fails) == 0
    elapsed_ms = max(1, (time.monotonic_ns() - t0) // 1_000_000)
    verdict = {
        "schema_version": 1,
        "mode": "model_evaluation",
        "early_aborted_on_violation": False,
        "trials": [
            {
                "trial": 1,
                "outcome": "held" if passed else "violated",
                "seed": 0,
                "duration_ms": elapsed_ms,
                "summary": f"repl-maint failures={len(fails)} min={res['effective_min_pool_size']} fwd={res['forwarded_feedback']}",
            }
        ],
        "failing_seeds": [] if passed else [0],
        "observed_affected_paths": [],
        "findings": {"contract_passed": passed, **res},
        "artifacts": [],
        "model_checks": [
            {
                "case_id": case_id,
                "case_sha256": case_digest(raw),
                "regime_id": REGIME_ID,
                "contract_passed": passed,
                "invariant_failures": fails[:16],
                "metrics": [
                    {
                        "metric_name": "idle_walsenders",
                        "value": float(res["idle_walsenders"]),
                        "ood_score": 0.0,
                        "component_breakdown": {},
                    }
                ],
                "elapsed_ms": elapsed_ms,
            }
        ],
        "evaluated_assumptions": [
            {
                "assumption_id": "prm-a1",
                "status": "held" if ("idle_walsender_retained" not in fails and "recovery_run_on_abandoned_wal" not in fails) else "falsified",
                "evidence": f"effective_min={res['effective_min_pool_size']} idle={res['idle_walsenders']}",
            },
            {
                "assumption_id": "prm-a2",
                "status": "held" if ("replication_feedback_stalled" not in fails and "new_cmd_bypassed_maintenance" not in fails) else "falsified",
                "evidence": f"forwarded={res['forwarded_feedback']} held_new={res['held_new_cmds']}",
            },
            {
                "assumption_id": "prm-a3",
                "status": "held" if "walsender_fatal_masked_by_epipe" not in fails else "falsified",
                "evidence": f"epipe_relayed_code={res['epipe_relayed_code']}",
            },
        ],
    }
    write_verdict(out_dir, verdict)


def run_calibration(out_dir: pathlib.Path) -> None:
    t0 = time.monotonic_ns()
    nominal = eval_scenario(NOMINAL_INPUT)

    c1 = eval_scenario({**NOMINAL_INPUT, "bug_keep_min_pool_size": True})
    c2 = eval_scenario({**NOMINAL_INPUT, "bug_run_recovery_on_abandoned_wal": True})
    c3 = eval_scenario({
        "maintenance_on": True,
        "streaming_copy_both": False,
        "commands": [{"type": "new_replication_command", "bug_bypass_maintenance": True}],
    })
    c4 = eval_scenario({**NOMINAL_INPUT, "bug_return_broken_pipe": True})
    pos_passed = (
        (1 if "idle_walsender_retained" in c1["failures"] else 0)
        + (1 if "recovery_run_on_abandoned_wal" in c2["failures"] else 0)
        + (1 if "new_cmd_bypassed_maintenance" in c3["failures"] else 0)
        + (1 if "walsender_fatal_masked_by_epipe" in c4["failures"] else 0)
    )

    single_chunk = eval_scenario({"maintenance_on": True, "streaming_copy_both": True, "commands": [{"type": "copy_data_feedback", "bytes": 34}]})
    split_chunk = eval_scenario({"maintenance_on": True, "streaming_copy_both": True, "commands": [{"type": "copy_data_feedback", "bytes": 16}, {"type": "copy_data_feedback", "bytes": 18}]})
    neg_passed = 1 if (single_chunk["failures"] == split_chunk["failures"] and split_chunk["forwarded_feedback"] == 2) else 0

    anchor_ok = len(nominal["failures"]) == 0
    all_ok = pos_passed == 4 and neg_passed == 1 and anchor_ok
    elapsed_ms = max(1, (time.monotonic_ns() - t0) // 1_000_000)
    verdict = {
        "schema_version": 1,
        "mode": "model_calibration",
        "early_aborted_on_violation": False,
        "trials": [
            {
                "trial": 1,
                "outcome": "held" if all_ok else "violated",
                "seed": 0,
                "duration_ms": elapsed_ms,
                "summary": f"nominal_fails={len(nominal['failures'])} pos={pos_passed}/4 neg={neg_passed}/1",
            }
        ],
        "failing_seeds": [] if all_ok else [0],
        "observed_affected_paths": [],
        "findings": {
            "positive_controls_passed": pos_passed,
            "positive_controls_total": 4,
            "negative_invariances_passed": neg_passed,
            "negative_invariances_total": 1,
            "reality_anchor_passed": anchor_ok,
        },
        "evaluated_assumptions": [
            {
                "assumption_id": "prm-a1",
                "status": "held" if ("idle_walsender_retained" in c1["failures"] and "recovery_run_on_abandoned_wal" in c2["failures"] and anchor_ok) else "falsified",
                "evidence": "replication pool keeps min() == 0, zero idle walsenders, skips recovery on abandoned WAL",
            },
            {
                "assumption_id": "prm-a2",
                "status": "held" if ("new_cmd_bypassed_maintenance" in c3["failures"] and anchor_ok) else "falsified",
                "evidence": "CopyData feedback forwards immediately while new commands outside stream stay held under MAINTENANCE ON",
            },
            {
                "assumption_id": "prm-a3",
                "status": "held" if ("walsender_fatal_masked_by_epipe" in c4["failures"] and anchor_ok) else "falsified",
                "evidence": "terminated walsender FATAL 57P01 relayed instead of 58000 Broken pipe",
            },
        ],
        "artifacts": [],
    }
    write_verdict(out_dir, verdict)


def main() -> None:
    out_dir = pathlib.Path(os.environ["PROVE_IT_OUTPUT_DIR"])
    case_file = os.environ.get("PROVE_IT_CASE_FILE")
    if case_file:
        run_visible_case(out_dir, pathlib.Path(case_file))
    else:
        run_calibration(out_dir)


if __name__ == "__main__":
    main()
