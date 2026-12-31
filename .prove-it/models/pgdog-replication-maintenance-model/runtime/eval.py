#!/usr/bin/env python3
"""Self-contained F1 PgDog replication-pool & MAINTENANCE ON model.

Models the requirements attached to the pgdog-replication-maintenance-model:
  * replication pools enforce effective min() == 0 (zero idle walsenders)
  * an abandoned CopyBoth / replication WAL stream checks in synchronously,
    closes the backend immediately, and never runs protocol recovery
  * MAINTENANCE ON forwards CopyData feedback but holds new commands outside
    an open CopyBoth stream
  * a terminated walsender's FATAL 57P01 survives a racing EPIPE write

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

    maintenance_on = bool(inp.get("maintenance_on", False))
    streaming = bool(inp.get("streaming_copy_both", False))
    abandoned_wal = bool(inp.get("abandoned_wal_stream", False))
    # A replication startup connection is replication_mode; an abandoned WAL
    # stream reaches check-in as a replication connection. Callers may set
    # replication_mode explicitly to model the streaming-only / mode-only paths.
    replication_mode = bool(
        inp.get("replication_mode", abandoned_wal or inp.get("replication_startup", False))
    )
    dirty = bool(
        inp.get("in_transaction", False)
        or inp.get("cleanup_needed", False)
        or inp.get("sync_prepared", False)
        or inp.get("needs_drain", False)
        or abandoned_wal
    )
    force_close = bool(inp.get("force_close", False))

    # Mutants of the two Recovery::new exclusion gates and the check-in
    # is_replication_connection() predicate.
    gate_replication = replication_mode and not bool(inp.get("bug_drop_replication_gate", False))
    gate_streaming = streaming and not bool(inp.get("bug_drop_streaming_gate", False))
    needed = (
        not gate_replication
        and not gate_streaming
        and not force_close
        and dirty
    )
    if abandoned_wal and bool(inp.get("bug_run_recovery_on_abandoned_wal", False)):
        needed = True

    # Server::is_replication_connection() is replication_mode() || streaming.
    is_replication_connection = (
        (replication_mode and not bool(inp.get("bug_drop_replication_predicate", False)))
        or (streaming and not bool(inp.get("bug_drop_streaming_predicate", False)))
    )
    parked_replication = bool(inp.get("bug_park_replication_connection", False)) and is_replication_connection

    recovery_spawned = needed
    recovery_commands_sent = 1 if needed else 0
    synchronous_checkin = not needed
    checked_out_after_checkin = 1 if needed else 0
    closed_connections = 1 if (not needed and is_replication_connection and not parked_replication) else 0
    synchronous_close = synchronous_checkin and is_replication_connection and not parked_replication
    parked_abandoned = 1 if (parked_replication and abandoned_wal) else 0

    idle_walsenders = effective_min + parked_abandoned

    forwarded_feedback = 0
    held_new_cmds = 0
    bypassed_new_cmds = 0
    epipe_relayed_code = str(inp.get("walsender_fatal_code", ""))

    for cmd in list(inp.get("commands") or []):
        ctype = str(cmd.get("type", ""))
        if ctype == "copy_data_feedback":
            if streaming:
                if cmd.get("bug_park_copydata", False) or inp.get("bug_park_copydata", False):
                    held_new_cmds += 1
                else:
                    forwarded_feedback += 1
            elif maintenance_on:
                held_new_cmds += 1
        elif ctype == "new_replication_command":
            if maintenance_on:
                if cmd.get("bug_bypass_maintenance", False) or inp.get("bug_bypass_maintenance", False):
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
    if abandoned_wal and (recovery_spawned or recovery_commands_sent > 0):
        failures.append("recovery_run_on_abandoned_wal")
    if abandoned_wal and (
        not synchronous_close
        or checked_out_after_checkin != 0
        or closed_connections != 1
    ):
        failures.append("abandoned_wal_not_closed_synchronously")
    if (
        streaming
        and any(str(c.get("type")) == "copy_data_feedback" for c in (inp.get("commands") or []))
        and forwarded_feedback == 0
    ):
        failures.append("replication_feedback_stalled")
    if bypassed_new_cmds > 0:
        failures.append("new_cmd_bypassed_maintenance")
    if inp.get("simulate_walsender_epipe", False) and epipe_relayed_code != "57P01":
        failures.append("walsender_fatal_masked_by_epipe")

    return {
        "failures": sorted(set(failures)),
        "effective_min_pool_size": effective_min,
        "idle_walsenders": idle_walsenders,
        "recovery_spawned": recovery_spawned,
        "recovery_commands_sent": recovery_commands_sent,
        "synchronous_checkin": synchronous_checkin,
        "synchronous_close": synchronous_close,
        "checked_out_after_checkin": checked_out_after_checkin,
        "closed_connections": closed_connections,
        "forwarded_feedback": forwarded_feedback,
        "held_new_cmds": held_new_cmds,
        "epipe_relayed_code": epipe_relayed_code,
    }


NOMINAL_INPUT: dict[str, object] = {
    "configured_min_pool_size": 2,
    "maintenance_on": True,
    "replication_mode": True,
    "streaming_copy_both": True,
    "abandoned_wal_stream": True,
    "in_transaction": True,
    "needs_drain": True,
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
                "summary": (
                    f"repl-maint failures={len(fails)} min={res['effective_min_pool_size']} "
                    f"sync_close={res['synchronous_close']} rec={res['recovery_commands_sent']} "
                    f"fwd={res['forwarded_feedback']}"
                ),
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
                "status": "held"
                if (
                    "idle_walsender_retained" not in fails
                    and "recovery_run_on_abandoned_wal" not in fails
                )
                else "falsified",
                "evidence": (
                    f"effective_min={res['effective_min_pool_size']} idle={res['idle_walsenders']} "
                    f"recovery_commands={res['recovery_commands_sent']}"
                ),
            },
            {
                "assumption_id": "prm-a2",
                "status": "held"
                if (
                    "replication_feedback_stalled" not in fails
                    and "new_cmd_bypassed_maintenance" not in fails
                )
                else "falsified",
                "evidence": f"forwarded={res['forwarded_feedback']} held_new={res['held_new_cmds']}",
            },
            {
                "assumption_id": "prm-a3",
                "status": "held" if "walsender_fatal_masked_by_epipe" not in fails else "falsified",
                "evidence": f"epipe_relayed_code={res['epipe_relayed_code']}",
            },
            {
                "assumption_id": "prm-a4",
                "status": "held"
                if (
                    "recovery_run_on_abandoned_wal" not in fails
                    and "abandoned_wal_not_closed_synchronously" not in fails
                )
                else "falsified",
                "evidence": (
                    f"synchronous_checkin={res['synchronous_checkin']} "
                    f"synchronous_close={res['synchronous_close']} "
                    f"checked_out_after={res['checked_out_after_checkin']} "
                    f"closed={res['closed_connections']} rec={res['recovery_commands_sent']}"
                ),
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
    c5 = eval_scenario({
        **NOMINAL_INPUT,
        "replication_mode": False,
        "streaming_copy_both": True,
        "abandoned_wal_stream": True,
        "bug_drop_streaming_gate": True,
    })
    c6 = eval_scenario({
        **NOMINAL_INPUT,
        "replication_mode": True,
        "streaming_copy_both": False,
        "abandoned_wal_stream": True,
        "bug_drop_replication_gate": True,
    })
    c7 = eval_scenario({**NOMINAL_INPUT, "bug_park_replication_connection": True})

    pos_passed = (
        (1 if "idle_walsender_retained" in c1["failures"] else 0)
        + (1 if "recovery_run_on_abandoned_wal" in c2["failures"] else 0)
        + (1 if "new_cmd_bypassed_maintenance" in c3["failures"] else 0)
        + (1 if "walsender_fatal_masked_by_epipe" in c4["failures"] else 0)
        + (1 if "recovery_run_on_abandoned_wal" in c5["failures"] else 0)
        + (1 if "recovery_run_on_abandoned_wal" in c6["failures"] else 0)
        + (
            1
            if (
                "idle_walsender_retained" in c7["failures"]
                and "abandoned_wal_not_closed_synchronously" in c7["failures"]
            )
            else 0
        )
    )

    single_chunk = eval_scenario({
        "maintenance_on": True,
        "streaming_copy_both": True,
        "abandoned_wal_stream": True,
        "commands": [{"type": "copy_data_feedback", "bytes": 34}],
    })
    split_chunk = eval_scenario({
        "maintenance_on": True,
        "streaming_copy_both": True,
        "abandoned_wal_stream": True,
        "commands": [
            {"type": "copy_data_feedback", "bytes": 16},
            {"type": "copy_data_feedback", "bytes": 18},
        ],
    })
    neg1 = (
        1
        if (
            single_chunk["failures"] == split_chunk["failures"]
            and split_chunk["forwarded_feedback"] == 2
        )
        else 0
    )

    # The abandoned-stream check-in verdict must not depend on whether the
    # connection is recognised via replication_mode or via CopyBoth streaming.
    mode_only = eval_scenario({
        "configured_min_pool_size": 2,
        "replication_mode": True,
        "streaming_copy_both": False,
        "abandoned_wal_stream": True,
        "in_transaction": True,
        "needs_drain": True,
    })
    stream_only = eval_scenario({
        "configured_min_pool_size": 2,
        "replication_mode": False,
        "streaming_copy_both": True,
        "abandoned_wal_stream": True,
        "in_transaction": True,
        "needs_drain": True,
    })
    neg2 = (
        1
        if (
            mode_only["failures"] == stream_only["failures"] == []
            and mode_only["synchronous_close"]
            and stream_only["synchronous_close"]
            and mode_only["recovery_commands_sent"] == 0
            and stream_only["recovery_commands_sent"] == 0
        )
        else 0
    )

    anchor_ok = len(nominal["failures"]) == 0
    all_ok = pos_passed == 7 and neg1 == 1 and neg2 == 1 and anchor_ok
    elapsed_ms = max(1, (time.monotonic_ns() - t0) // 1_000_000)

    prm_a1_ok = (
        "idle_walsender_retained" in c1["failures"]
        and "recovery_run_on_abandoned_wal" in c2["failures"]
        and anchor_ok
    )
    prm_a4_ok = (
        "recovery_run_on_abandoned_wal" in c2["failures"]
        and "recovery_run_on_abandoned_wal" in c5["failures"]
        and "recovery_run_on_abandoned_wal" in c6["failures"]
        and "idle_walsender_retained" in c7["failures"]
        and "abandoned_wal_not_closed_synchronously" in c7["failures"]
        and neg2 == 1
        and anchor_ok
    )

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
                "summary": (
                    f"nominal_fails={len(nominal['failures'])} pos={pos_passed}/7 "
                    f"neg={neg1 + neg2}/2"
                ),
            }
        ],
        "failing_seeds": [] if all_ok else [0],
        "observed_affected_paths": [],
        "findings": {
            "positive_controls_passed": pos_passed,
            "positive_controls_total": 7,
            "negative_invariances_passed": neg1 + neg2,
            "negative_invariances_total": 2,
            "reality_anchor_passed": anchor_ok,
        },
        "evaluated_assumptions": [
            {
                "assumption_id": "prm-a1",
                "status": "held" if prm_a1_ok else "falsified",
                "evidence": "replication pool keeps min() == 0, zero idle walsenders, skips recovery on abandoned WAL",
            },
            {
                "assumption_id": "prm-a2",
                "status": "held"
                if ("new_cmd_bypassed_maintenance" in c3["failures"] and anchor_ok)
                else "falsified",
                "evidence": "CopyData feedback forwards immediately while new commands outside stream stay held under MAINTENANCE ON",
            },
            {
                "assumption_id": "prm-a3",
                "status": "held"
                if ("walsender_fatal_masked_by_epipe" in c4["failures"] and anchor_ok)
                else "falsified",
                "evidence": "terminated walsender FATAL 57P01 relayed instead of 58000 Broken pipe",
            },
            {
                "assumption_id": "prm-a4",
                "status": "held" if prm_a4_ok else "falsified",
                "evidence": (
                    "abandoned CopyBoth/replication WAL streams check in synchronously, "
                    "close the backend immediately, and send zero recovery commands"
                ),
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
