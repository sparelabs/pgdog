#!/usr/bin/env python3
"""Self-contained F1 PgDog pool-waiter, cancellation, FORCE_RELOAD, and partial-request model.

Zero network calls, zero real GCP.
"""
from __future__ import annotations

import hashlib
import json
import os
import pathlib
import time

REGIME_ID = "01a2a200-0000-7301-8101-00d060030101"


def eval_scenario(inp: dict[str, object]) -> dict[str, object]:
    events = list(inp.get("events") or [])
    pool_gen = 1
    active = 0
    idle = int(inp.get("initial_idle", 1))
    created = idle
    closed = 0
    leaked = 0
    partial_frame_expected = ""
    partial_frame_observed = ""
    stale_gen_served = False
    unbound_rebound = True
    maintenance_on = False
    retired_interrupted_57p01 = True

    for ev in events:
        kind = str(ev.get("kind", ""))
        if kind == "maintenance_on":
            maintenance_on = True
        elif kind == "maintenance_off":
            maintenance_on = False
        elif kind == "buffer_partial_extended":
            partial_frame_expected = str(ev.get("payload", "Parse:stmt1"))
            partial_frame_observed = partial_frame_expected
        elif kind == "force_reload":
            pool_gen += 1
            if ev.get("truncate_partial", False):
                partial_frame_observed = ""
            if ev.get("skip_interrupt_first_checkout", False) and active > 0:
                retired_interrupted_57p01 = False
            if ev.get("drop_unbound_waiter", False) and maintenance_on:
                unbound_rebound = False
        elif kind == "checkout_and_cancel":
            if idle > 0:
                idle -= 1
            else:
                created += 1
            active += 1
            if ev.get("leak_on_cancel", False):
                leaked += 1
                active -= 1
            else:
                active -= 1
                idle += 1
        elif kind == "handoff_waiter_dropped":
            if idle > 0:
                idle -= 1
            else:
                created += 1
            active += 1
            if ev.get("leak_on_drop", False):
                leaked += 1
                active -= 1
            else:
                active -= 1
                idle += 1
        elif kind == "serve_write":
            req_gen = int(ev.get("pool_gen", pool_gen))
            if req_gen < pool_gen:
                stale_gen_served = True
        elif kind == "close_idle":
            if idle > 0:
                idle -= 1
                closed += 1

    conserved = (created == active + idle + closed) and (leaked == 0)
    partial_ok = partial_frame_observed == partial_frame_expected
    failures: list[str] = []
    if not conserved:
        failures.append("backend_connection_leak")
    if not partial_ok:
        failures.append("split_extended_request_truncated")
    if not retired_interrupted_57p01:
        failures.append("force_reload_missed_57p01_interrupt")
    if stale_gen_served:
        failures.append("stale_pool_generation_served")
    if not unbound_rebound:
        failures.append("unbound_session_dropped_on_reload")

    canon_key = f"gen={pool_gen}|c={created}|a={active}|i={idle}|x={closed}|l={leaked}|f={','.join(sorted(set(failures)))}"
    return {
        "failures": sorted(set(failures)),
        "leaked": leaked,
        "conserved": conserved,
        "partial_ok": partial_ok,
        "pool_gen": pool_gen,
        "state_key": canon_key,
    }


NOMINAL_EVENTS = [
    {"kind": "maintenance_on"},
    {"kind": "buffer_partial_extended", "payload": "Parse:s1+Bind:s1"},
    {"kind": "checkout_and_cancel"},
    {"kind": "handoff_waiter_dropped"},
    {"kind": "force_reload"},
    {"kind": "serve_write", "pool_gen": 2},
    {"kind": "maintenance_off"},
]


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
                "summary": f"pool-waiter failures={len(fails)} leaked={res['leaked']}",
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
                        "metric_name": "leaked_connections",
                        "value": float(res["leaked"]),
                        "ood_score": 0.0,
                        "component_breakdown": {},
                    }
                ],
                "elapsed_ms": elapsed_ms,
            }
        ],
        "evaluated_assumptions": [
            {
                "assumption_id": "ppw-a1",
                "status": "held" if res["conserved"] else "falsified",
                "evidence": f"conserved={res['conserved']} leaked={res['leaked']}",
            },
            {
                "assumption_id": "ppw-a2",
                "status": "held" if res["partial_ok"] else "falsified",
                "evidence": f"partial_ok={res['partial_ok']}",
            },
            {
                "assumption_id": "ppw-a3",
                "status": "held" if ("stale_pool_generation_served" not in fails and "force_reload_missed_57p01_interrupt" not in fails) else "falsified",
                "evidence": f"failures={fails}",
            },
        ],
    }
    write_verdict(out_dir, verdict)


def run_calibration(out_dir: pathlib.Path) -> None:
    t0 = time.monotonic_ns()
    nominal = eval_scenario({"initial_idle": 1, "events": NOMINAL_EVENTS})

    c1 = eval_scenario({"initial_idle": 1, "events": [{"kind": "checkout_and_cancel", "leak_on_cancel": True}]})
    c2 = eval_scenario({"initial_idle": 1, "events": [{"kind": "handoff_waiter_dropped", "leak_on_drop": True}]})
    c3 = eval_scenario({"initial_idle": 1, "events": [{"kind": "buffer_partial_extended"}, {"kind": "force_reload", "truncate_partial": True}]})
    pos_passed = (
        (1 if "backend_connection_leak" in c1["failures"] else 0)
        + (1 if "backend_connection_leak" in c2["failures"] else 0)
        + (1 if "split_extended_request_truncated" in c3["failures"] else 0)
    )

    r1 = eval_scenario({"initial_idle": 1, "events": [{"kind": "checkout_and_cancel", "waiter_id": "w-alpha"}]})
    r2 = eval_scenario({"initial_idle": 1, "events": [{"kind": "checkout_and_cancel", "waiter_id": "w-beta"}]})
    neg_passed = 1 if r1["state_key"] == r2["state_key"] else 0

    anchor_ok = len(nominal["failures"]) == 0
    all_ok = pos_passed == 3 and neg_passed == 1 and anchor_ok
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
                "summary": f"nominal_fails={len(nominal['failures'])} pos={pos_passed}/3 neg={neg_passed}/1",
            }
        ],
        "failing_seeds": [] if all_ok else [0],
        "observed_affected_paths": [],
        "findings": {
            "positive_controls_passed": pos_passed,
            "positive_controls_total": 3,
            "negative_invariances_passed": neg_passed,
            "negative_invariances_total": 1,
            "reality_anchor_passed": anchor_ok,
        },
        "evaluated_assumptions": [
            {
                "assumption_id": "ppw-a1",
                "status": "held" if ("backend_connection_leak" in c1["failures"] and "backend_connection_leak" in c2["failures"] and anchor_ok) else "falsified",
                "evidence": "checkout cancellation and dropped waiter handoff conserve connections",
            },
            {
                "assumption_id": "ppw-a2",
                "status": "held" if ("split_extended_request_truncated" in c3["failures"] and anchor_ok) else "falsified",
                "evidence": "split extended-protocol request retained across FORCE_RELOAD",
            },
            {
                "assumption_id": "ppw-a3",
                "status": "held" if anchor_ok else "falsified",
                "evidence": "FORCE_RELOAD retires old pool generation and rebinds unbound maintenance waiters",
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
