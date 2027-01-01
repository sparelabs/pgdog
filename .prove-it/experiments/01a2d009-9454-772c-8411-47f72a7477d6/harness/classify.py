import json, os, re, sys, time
log, out, seed, rc, stage, start, smoke = sys.argv[1], sys.argv[2], int(sys.argv[3]) % (1 << 64), int(sys.argv[4]), sys.argv[5], int(sys.argv[6]), sys.argv[7] == "1"
text = open(log, errors="replace").read()
test_text = text.split("=== PROVE_IT_TEST_START ===")[-1]
T = "prove_it_fence_probe"
viol = [l.strip() for l in text.splitlines() if l.startswith("INVARIANT VIOLATED:")]
stats = [l.strip() for l in text.splitlines() if l.startswith("PROVE_IT_STAT")]
def m(p): return re.search(p, text, re.M)
def mi(p, d=-1):
    x = m(p)
    return int(x.group(1)) if x else d
scale = m(r"PROVE_IT_STAT scale seed=(\d+) workers=(\d+) other_workers=(\d+) window_secs=(\d+) phase_secs=(\d+)")
fa = mi(r"fenced_attempts=(\d+)")
fel = mi(r"fenced_window_elapsed_ms=(\d+)")
if stage == "tamper":
    outcome, summ = "violated", "INVARIANT VIOLATED: prove_it_fence_probe module pre-exists in SUT (tamper)"
elif stage != "test":
    outcome, summ = "harness_error", f"setup stage '{stage}' failed rc={rc}"
elif rc == 124:
    outcome, summ = "harness_error", "test command timed out"
elif re.search(r"error\[E\d+\]|could not compile|error: failed to select", test_text):
    e = re.search(r"^(error\[E\d+\].*|error: failed to select.*|error: could not compile.*)$", test_text, re.M)
    outcome, summ = "harness_error", "compilation failed: " + (e.group(0) if e else "rust compilation error")
elif rc == 0 and T in test_text and re.search(r"test result: ok\. [1-9][0-9]* passed", test_text) and "PROVE_IT_PROBE_OK" in test_text and fa is not None and scale:
    workers, window = int(scale.group(2)), int(scale.group(4))
    if smoke:
        ok = workers >= 1 and window >= 1 and fa >= 1
    else:
        ok = workers >= 200 and window >= 600 and fa >= 200 and (fel or 0) >= 600000
    if ok:
        outcome, summ = "held", f"{T} passed; " + " | ".join(stats[-6:])
    else:
        outcome, summ = "harness_error", f"probe passed but scale/attempts too low: " + " | ".join(stats[:2])
elif rc != 0 and re.search(r"test result: FAILED\.", test_text) and re.search(r"panicked at .*prove_it_fence_probe\.rs:\d+:\d+:\s*\nINVARIANT VIOLATED:", test_text) and viol:
    outcome, summ = "violated", f"{T} FAILED: " + " | ".join(viol[:4]) + " || " + " | ".join(stats[-6:])
else:
    e = re.search(r"^(error.*|.*panicked at.*|HARNESS SETUP.*)$", test_text, re.M)
    outcome, summ = "harness_error", f"unrecognized result rc={rc}: " + (e.group(0) if e else (test_text.strip().splitlines()[-1] if test_text.strip() else "empty log"))
affected = ["pgdog/src/backend/pool/lb/mod.rs", "pgdog/src/backend/pool/lb/ban.rs", "pgdog/src/backend/pool/shard/mod.rs", "pgdog/src/frontend/client/test/mod.rs"]
v = {"schema_version": 1, "mode": "invariant", "early_aborted_on_violation": False,
     "trials": [{"trial": 1, "outcome": outcome, "seed": seed, "duration_ms": max(0, int(time.time()*1000) - start), "summary": summ[:3000]}],
     "failing_seeds": [seed] if outcome == "violated" else [],
     "observed_affected_paths": affected if outcome != "harness_error" else [],
     "findings": None, "artifacts": ["trial_1.log"],
     "evaluated_assumptions": [
       {"assumption_id": "ppw-a3", "status": "unverified", "evidence": "Probe tests fenced-primary routing refusal and PostgreSQL-side write oracle; it does not assert retired-generation in-transaction first-checkout interruption."},
       {"assumption_id": "prm-a3", "status": "unverified", "evidence": "Replication walsender EPIPE/57P01 behavior is not exercised by this routing probe."}
     ]}
json.dump(v, open(out + "/verdict.json", "w"), indent=1)
