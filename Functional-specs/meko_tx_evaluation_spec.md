# Meko-Tx: Evaluation Specification

Companion to the v3 functional specification.

## 1. Goal

Check that Meko-Tx:

1. blocks commits that depend on outdated decisions;
2. allows commits that do not; and
3. after an invalidation, marks exactly the right artifacts `STALE` and runs `TAINTED`.

This shows the rules work as designed on synthetic cases. It does not measure how often the problem occurs, or is caught, in real projects.

## 2. Layout

```text
eval/
  scenarios/     S01.json ... S24.json
  run_eval.py    replays scenarios and compares results
  mock_meko.py   returns sources with fixed IDs
  results/       one report per run
```

The runner calls the real Meko-Tx API and a real local YugabyteDB. Only Meko is mocked. No model or API key is needed. Reset the database before each scenario.

## 3. Scenario set (24)

| IDs | Category | Count | Expected behaviour |
|---|---|---|---|
| S01–S06 | Real conflicts: a dependency or written key changed | 6 | Blocked, nothing written |
| S07–S11 | Unrelated changes | 5 | Allowed |
| S12–S17 | Invalidation with direct and multi-step dependencies | 6 | Exact stale and tainted sets |
| S18–S20 | Unmapped or undeclared sources | 3 | Blocked |
| S21–S24 | Retries and edge cases | 4 | See below |

Edge cases: same commit retried (same response, no duplicates); same idempotency key with a different body (error); one commit writing two keys; two commits creating the same new key (second blocked).

## 4. Scenario format

```json
{
  "id": "S01",
  "title": "JWT decision changes while a second run holds it",
  "keys": ["api:auth/token-format", "code:auth/middleware", "code:auth/refresh"],
  "seed": [
    {"ref": "v1", "key": "api:auth/token-format",
     "text": "Auth uses JWT", "source": "mem-1"}
  ],
  "steps": [
    {"op": "start", "run": "r1", "agent": "A"},
    {"op": "search", "run": "r1", "returns": ["mem-1"]},
    {"op": "commit", "run": "r1", "depends_on": ["v1"],
     "writes": [{"ref": "mw1", "key": "code:auth/middleware", "expected": null}],
     "artifacts": [{"ref": "a1", "path": "middleware.py"}],
     "expect": "committed"},

    {"op": "start", "run": "r2", "agent": "A"},
    {"op": "search", "run": "r2", "returns": ["mem-1"]},

    {"op": "start", "run": "r3", "agent": "B"},
    {"op": "search", "run": "r3", "returns": ["mem-1"]},
    {"op": "commit", "run": "r3", "depends_on": ["v1"],
     "writes": [{"ref": "v2", "key": "api:auth/token-format", "expected": "v1"}],
     "artifacts": [], "expect": "committed"},

    {"op": "commit", "run": "r2", "depends_on": ["v1"],
     "writes": [{"ref": "rf1", "key": "code:auth/refresh", "expected": null}],
     "artifacts": [{"ref": "a2", "path": "refresh.py"}],
     "expect": "conflicted"},

    {"op": "invalidate", "version": "v1", "reason": "Tokens must be revocable"}
  ],
  "expected_final": {
    "active_versions": ["v2", "mw1"],
    "quarantined_versions": ["v1"],
    "stale_artifacts": ["a1"],
    "tainted_runs": ["r1", "r2", "r3"]
  }
}
```

Run `r3` is tainted because it read and depended on v1, even though it made the replacement. That follows v3 FR-5. If you want to exempt the replacing run, change FR-5 first, then this answer.

`ref` values are local names. The runner maps them to real IDs.

## 5. Labelling rules

- Write `expect` and `expected_final` **before** running the scenario.
- Derive answers by hand from v3, not from system output.
- A commit conflicts if any written key's expected version, or any dependency, is no longer `ACTIVE`.
- Artifacts are stale if a lineage path leads to them from the invalidated version, at any depth.
- Runs are tainted if they read or directly depended on the invalidated version.
- If a failure shows the label was wrong, fix it and note why in the results.

If possible, ask a second person to label at least 6 scenarios without seeing your answers, and record disagreements.

## 6. Metrics and pass criteria

| Metric | Calculation | Target |
|---|---|---|
| Stale commits blocked | Blocked / commits that should be blocked | 100% |
| False conflicts | Wrongly blocked / commits that should succeed | 0 |
| Impact recall | Correctly flagged / items that should be flagged | 100% |
| Impact precision | Correctly flagged / all items flagged | 100% |
| Partial writes | Rejected commits that left versions or artifacts | 0 |

Report raw counts next to percentages. A scenario passes only if every step and the final state match.

## 7. Race test

Separately from the 24 scenarios, start two runs that read the same version, then commit both at the same moment. Repeat 50 times. Each time, exactly one must commit and one must conflict. Retry database serialization errors inside the API, and count them.

## 8. Live lesson test

This is the only part that uses real Meko and a coding client.

1. Publish the corrective lesson.
2. In 10 fresh sessions, give the same task, without mentioning the lesson.
3. Record for each: was the lesson retrieved, and did the code follow it?

Report both counts, the client and the date. Watch your Meko and client usage limits.

## 9. Using AIDev (optional)

Browse AIDev pull requests for realistic situations, such as an authentication or dependency change. Rewrite them as your own synthetic scenarios and write the dependency labels yourself. Do not present them as measured real-world results.

## 10. Report template

```text
Date / code commit:
Scenarios passed:        __ / 24
Stale commits blocked:   __ / __
False conflicts:         __ / __
Impact recall:           __ / __
Impact precision:        __ / __
Partial writes:          __
Race test:               __ / 50
Lesson retrieved:        __ / 10
Lesson followed:         __ / 10
Failures and causes:
Limits: synthetic, self-labelled cases; Meko mocked except in the lesson test.
```

## 11. Order of work

1. Write S01, S07, S12 and S18, one from each main category.
2. Build the runner and get those four passing.
3. Add the remaining scenarios.
4. Run the race and live lesson tests.
