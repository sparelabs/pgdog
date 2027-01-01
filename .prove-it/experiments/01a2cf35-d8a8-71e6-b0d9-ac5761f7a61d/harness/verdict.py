import json, os, sys, time
out, outcome, seed, start_ms, summary = sys.argv[1], sys.argv[2], int(sys.argv[3]) % (1 << 64), int(sys.argv[4]), sys.argv[5]
v = {"schema_version": 1, "mode": "invariant", "early_aborted_on_violation": False,
     "trials": [{"trial": 1, "outcome": outcome, "seed": seed,
                 "duration_ms": max(0, int(time.time() * 1000) - start_ms), "summary": summary[:2000]}],
     "failing_seeds": [seed] if outcome == "violated" else [],
     "observed_affected_paths": ["pgdog/src/backend/pool/lb/mod.rs"] if outcome == "violated" else [],
     "findings": None, "artifacts": ["trial_1.log"]}
with open(os.path.join(out, "verdict.json"), "w") as f:
    json.dump(v, f)
