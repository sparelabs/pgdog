import json, os, re, sys, time

# argv: log out seed rc stage start smoke ppw_rc prm_rc main_rc
log, out = sys.argv[1], sys.argv[2]
seed = int(sys.argv[3]) % (1 << 64)
rc = int(sys.argv[4])
stage = sys.argv[5]
start = int(sys.argv[6])
smoke = sys.argv[7] == "1"
ppw_rc, prm_rc, main_rc = int(sys.argv[8]), int(sys.argv[9]), int(sys.argv[10])
text = open(log, errors="replace").read()
PROBE_SEED = seed % (1 << 32)

T = "prove_it_fence_probe"
PPW_T = "test_force_reload_interrupts_first_checkout_in_transaction"
PRM_T = "test_terminated_walsender_fatal_survives_a_failed_write"

def section(start_marker, end_marker=None):
    if start_marker not in text:
        return ""
    part = text.split(start_marker, 1)[1]
    if end_marker and end_marker in part:
        part = part.split(end_marker, 1)[0]
    return part

build_text = text.split("=== PROVE_IT_PPW_A3_START ===", 1)[0]
ppw_text = section("=== PROVE_IT_PPW_A3_START ===", "=== PROVE_IT_PRM_A3_START ===")
prm_text = section("=== PROVE_IT_PRM_A3_START ===", "=== PROVE_IT_MAIN_START ===")
main_text = section("=== PROVE_IT_MAIN_START ===")

def test_ok(body, name):
    # --nocapture can interleave test stdout on the "test <name> ..." line.
    return (re.search(r"^test \S*" + re.escape(name) + r"\S* \.\.\.", body, re.M) is not None
            and re.search(r"test result: ok\. [1-9][0-9]* passed", body) is not None)

def test_failed(body, name):
    return (re.search(r"^test \S*" + re.escape(name) + r"\S* \.\.\.", body, re.M) is not None
            and re.search(r"test result: FAILED\.", body) is not None)

ppw_pass = ppw_rc == 0 and test_ok(ppw_text, PPW_T)
ppw_fail = ppw_rc != 0 and test_failed(ppw_text, PPW_T)
prm_pass = prm_rc == 0 and test_ok(prm_text, PRM_T)
prm_fail = prm_rc != 0 and test_failed(prm_text, PRM_T)
ppw_status = "held" if ppw_pass else ("falsified" if ppw_fail else "unverified")
prm_status = "held" if prm_pass else ("falsified" if prm_fail else "unverified")

main_viol = [l.strip() for l in main_text.splitlines() if l.startswith("INVARIANT VIOLATED:")]
ppw_viol = [l.strip() for l in ppw_text.splitlines() if l.startswith("INVARIANT VIOLATED:")]
prm_viol = [l.strip() for l in prm_text.splitlines() if l.startswith("INVARIANT VIOLATED:")]
all_stats = [l.strip() for l in main_text.splitlines() if l.startswith("PROVE_IT_STAT")]

def m1(pat, body):
    x = re.search(pat, body, re.M)
    return x.group(1) if x else None

scale = re.search(r"PROVE_IT_STAT scale seed=(\d+) workers=(\d+) other_workers=(\d+) window_secs=(\d+) phase_secs=(\d+)", main_text)
poll_ms = m1(r"PROVE_IT_STAT health_poll_ms=(\d+)", main_text)
fa = m1(r"fenced_attempts=(\d+)", main_text)
fel = m1(r"fenced_window_elapsed_ms=(\d+)", main_text)
main_passed = (main_rc == 0 and test_ok(main_text, T)
               and "PROVE_IT_PROBE_OK" in main_text)
main_failed = (main_rc != 0 and test_failed(main_text, T)
               and len(main_viol) > 0 and "HARNESS SETUP" not in main_text)

compile_err = re.search(
    r"^(error\[E\d+\].*|error: could not compile.*|error: failed to select.*|error: linking.*)$",
    build_text, re.M)
toolchain_err = re.search(
    r"(failed to select a version|no matching package|offline mode|failed to load source|can't find crate)",
    build_text, re.I)

outcome = "harness_error"
summary = ""
affected = [
    "pgdog/src/backend/pool/lb/mod.rs",
    "pgdog/src/backend/pool/lb/ban.rs",
    "pgdog/src/backend/pool/shard/mod.rs",
    "pgdog/src/backend/databases.rs",
    "pgdog/src/frontend/client/test/mod.rs",
    "pgdog/src/frontend/client/mod.rs",
    "pgdog/src/backend/server.rs",
]

if stage == "tamper":
    outcome = "violated"
    summary = "prove_it_fence_probe FAILED (tamper): INVARIANT VIOLATED: prove_it_fence_probe module pre-exists in SUT"
elif stage in ("init", "shim", "inject", "postgres"):
    outcome = "harness_error"
    summary = f"setup stage '{stage}' failed rc={rc}"
elif stage == "build":
    outcome = "harness_error"
    if compile_err:
        summary = "compilation failed: " + compile_err.group(0).strip()
    elif toolchain_err:
        e = toolchain_err.group(0)
        summary = f"toolchain/offline resolution failed during build rc={rc}: {e}"
    else:
        lines = [l.strip() for l in build_text.splitlines() if l.strip()]
        summary = f"build failed rc={rc}: " + (" | ".join(lines[-4:]) if lines else "no build output")
elif main_failed or (main_passed and (ppw_fail or prm_fail)):
    outcome = "violated"
    if main_failed:
        summary = f"{T} FAILED: " + " | ".join(main_viol[:4]) + " || " + " | ".join(all_stats[-6:])
    else:
        marks = (ppw_viol + prm_viol) or ["INVARIANT VIOLATED: world-model assumption test failed"]
        summary = f"{PPW_T if ppw_fail else PRM_T} FAILED: " + " | ".join(marks[:3])
elif (ppw_fail or prm_fail) and (ppw_viol or prm_viol):
    outcome = "violated"
    marks = (ppw_viol + prm_viol)[:4]
    summary = f"world-model assumption test FAILED: " + " | ".join(marks)
elif (main_rc == 124 or ppw_rc == 124 or prm_rc == 124):
    outcome = "harness_error"
    summary = ("test command timed out: "
               + f"main_rc={main_rc} ppw_rc={ppw_rc} prm_rc={prm_rc}")
elif main_passed:
    scale_ok = False
    detail = "missing scale/stat output"
    if scale and fa is not None and fel is not None and poll_ms is not None:
        ps, workers, window = int(scale.group(1)), int(scale.group(2)), int(scale.group(4))
        fa_i, fel_i, poll_i = int(fa), int(fel), int(poll_ms)
        if ps != PROBE_SEED:
            detail = f"printed seed {ps} != trial probe seed {PROBE_SEED}"
        elif smoke:
            scale_ok = workers >= 1 and window >= 1 and fa_i >= 1 and poll_i == 1000
            detail = f"smoke scale workers={workers} window={window} attempts={fa_i} poll_ms={poll_i}"
        else:
            scale_ok = (workers >= 200 and window >= 600 and fa_i >= 200
                        and fel_i >= 600000 and poll_i == 1000)
            detail = (f"scale workers={workers} window={window} attempts={fa_i} "
                      f"elapsed_ms={fel_i} poll_ms={poll_i}")
    if scale_ok and ppw_status == "held" and prm_status == "held":
        outcome = "held"
        summary = f"{T} passed; ppw-a3={ppw_status} prm-a3={prm_status}; " + " | ".join(all_stats[-6:])
    elif scale_ok and ppw_status != "falsified" and prm_status != "falsified":
        outcome = "harness_error"
        summary = f"{T} passed but world-model assumption tests did not both pass: ppw={ppw_status} prm={prm_status}"
    else:
        outcome = "harness_error"
        summary = f"{T} passed but scale/attempts check failed: {detail}"
else:
    outcome = "harness_error"
    e = re.search(r"^(error.*|.*panicked at.*|HARNESS SETUP.*)$", main_text, re.M)
    tail = e.group(0) if e else (main_text.strip().splitlines()[-1] if main_text.strip() else "empty main log")
    summary = f"unrecognized result rc={rc} main_rc={main_rc} ppw_rc={ppw_rc} prm_rc={prm_rc}: {tail}"

if outcome == "harness_error" and compile_err:
    summary = "compilation failed: " + compile_err.group(0).strip()

v = {
    "schema_version": 1,
    "mode": "invariant",
    "early_aborted_on_violation": False,
    "trials": [{
        "trial": 1,
        "outcome": outcome,
        "seed": seed,
        "duration_ms": max(0, int(time.time() * 1000) - start),
        "summary": summary[:3000],
    }],
    "failing_seeds": [seed] if outcome == "violated" else [],
    "observed_affected_paths": affected if outcome != "harness_error" else [],
    "findings": None,
    "artifacts": ["trial_1.log"],
    "evaluated_assumptions": [
        {
            "assumption_id": "ppw-a3",
            "status": ppw_status,
            "evidence": f"cargo test --bin pgdog {PPW_T}: rc={ppw_rc}; "
                        + ("named test passed" if ppw_pass else
                           "named test failed" if ppw_fail else "not conclusively run"),
        },
        {
            "assumption_id": "prm-a3",
            "status": prm_status,
            "evidence": f"cargo test --bin pgdog {PRM_T}: rc={prm_rc}; "
                        + ("named test passed" if prm_pass else
                           "named test failed" if prm_fail else "not conclusively run"),
        },
    ],
}
with open(os.path.join(out, "verdict.json"), "w") as f:
    json.dump(v, f, indent=1)
