import json, re, sys, time
log, out, seed, rc, stage, start = sys.argv[1], sys.argv[2], int(sys.argv[3]) % (1 << 64), int(sys.argv[4]), sys.argv[5], int(sys.argv[6])
text = open(log, errors="replace").read()
T = "prove_it_fence_probe"
viol = [l.strip() for l in text.splitlines() if l.startswith("INVARIANT VIOLATED:")]
stats = [l.strip() for l in text.splitlines() if l.startswith("PROVE_IT_STAT")]
def m(p): return re.search(p, text, re.M)
fa = m(r"fenced_attempts=(\d+)")
fw = m(r"workers=(\d+) other_workers=(\d+) window_secs=(\d+)")
if stage == "tamper":
    outcome, summ = "violated", "INVARIANT VIOLATED: prove_it_fence_probe module pre-exists in SUT (tamper)"
elif stage != "test":
    outcome, summ = "harness_error", f"setup stage '{stage}' failed rc={rc}"
elif rc == 124:
    outcome, summ = "harness_error", "test command timed out"
elif re.search(r"error\[E\d+\]|could not compile", text):
    e = m(r"^error.*$")
    outcome, summ = "harness_error", "compilation failed: " + (e.group(0) if e else "")
elif rc == 0 and T in text and m(r"test result: ok\. [1-9][0-9]* passed") and "PROVE_IT_PROBE_OK" in text and fa and int(fa.group(1)) >= 1 and fw and int(fw.group(1)) >= 200 and int(fw.group(3)) >= 600:
    outcome, summ = "held", f"{T} passed; " + " | ".join(stats[-6:])
elif rc != 0 and m(r"test result: FAILED\. 0 passed; 1 failed") and m(rf"panicked at .*{T}\.rs:\d+:\d+:\s*\nINVARIANT VIOLATED:") and viol:
    outcome, summ = "violated", f"{T} FAILED: " + " | ".join(viol[:4]) + " || " + " | ".join(stats[-6:])
else:
    e = m(r"^(error.*|.*panicked at.*|HARNESS SETUP.*)$")
    outcome, summ = "harness_error", f"unrecognized result rc={rc}: " + (e.group(0) if e else text.strip().splitlines()[-1:][0] if text.strip() else "empty log")
v = {"schema_version": 1, "mode": "invariant", "early_aborted_on_violation": False,
     "trials": [{"trial": 1, "outcome": outcome, "seed": seed, "duration_ms": max(0, int(time.time()*1000) - start), "summary": summ[:3000]}],
     "failing_seeds": [seed] if outcome == "violated" else [],
     "observed_affected_paths": ["pgdog/src/backend/pool/lb/mod.rs", "pgdog/src/backend/pool/lb/ban.rs", "pgdog/src/backend/pool/shard/mod.rs", "pgdog/src/frontend/client/test/mod.rs"] if outcome == "violated" else [],
     "findings": None, "artifacts": ["trial_1.log"],
     "evaluated_assumptions": [{"assumption_id": "ppw-a3", "status": "unverified", "evidence": "Probe tests fenced-primary routing refusal and 57P01-independent write oracle; it does not assert retired-generation in-transaction first-checkout interruption."}]}
json.dump(v, open(out + "/verdict.json", "w"), indent=1)
