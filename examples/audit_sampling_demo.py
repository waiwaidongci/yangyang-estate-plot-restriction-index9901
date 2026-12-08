#!/usr/bin/env python3
"""Reproduce the 图则班 monthly audit sampling scenario end to end.

Builds a deterministic 4000-action month (a concentrated publish flood plus
earlier withdraw/restore actions with enriched anomaly rates), submits it to
the service through the normal Application dispatch, reruns the fixed window,
records a late withdrawal batch via 补录 backfill, and prints the four read-back
sections plus the acceptance checks (determinism, uniqueness, risk coverage,
3 pp estimate accuracy, late inclusion).

Run from the repository root:

    python3 examples/audit_sampling_demo.py
    python3 examples/audit_sampling_demo.py --serve-http   # also times HTTP reads
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from service.application import Application  # noqa: E402
from service.domain import workflow  # noqa: E402


def build_month(seed: int = 7):
    rnd = random.Random(seed)
    actions = []
    sequence = 0
    for kind, count, anomaly_probability in (
        ("withdraw", 200, 0.50),
        ("restore", 200, 0.40),
        ("publish", 3600, 0.02),
    ):
        for _ in range(count):
            sequence += 1
            day = rnd.choice((20, 20, 21)) if kind == "publish" else rnd.randint(1, 28)
            actions.append({
                "id": f"ACT-{sequence:05d}",
                "type": kind,
                "timestamp": f"2026-11-{day:02d}T{rnd.randint(0, 23):02d}:"
                             f"{rnd.randint(0, 59):02d}:00Z",
                "anomaly": rnd.random() < anomaly_probability,
            })
    rnd.shuffle(actions)
    return actions


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=None, help="SQLite path (default: temporary)")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--quota", type=int, default=200)
    args = parser.parse_args(argv)

    directory = None
    if args.db:
        db_path = Path(args.db)
    else:
        directory = tempfile.TemporaryDirectory()
        db_path = Path(directory.name) / "audit-demo.sqlite3"
    app = Application(db_path, workflow.configure, workflow.ACTIONS)

    actions = build_month(args.seed)
    full_rate = sum(a["anomaly"] for a in actions) / len(actions)
    payload = {
        "window": {"key": "2026-11", "start": "2026-11-01T00:00:00Z",
                   "end": "2026-11-30T23:59:59Z"},
        "team": "图则班",
        "quota": args.quota,
        "actions": actions,
    }

    started = time.perf_counter()
    plan, _ = app.dispatch("audit-sample", payload)
    submit_ms = (time.perf_counter() - started) * 1000

    rerun, _ = app.dispatch("audit-sample", payload)
    late = [{"id": f"LATE-W-{i}", "type": "withdraw",
             "timestamp": "2026-11-30T22:30:00Z", "anomaly": True}
            for i in range(3)]
    backfill, _ = app.dispatch("audit-backfill",
                               {"window_key": "2026-11", "team": "图则班", "actions": late})
    readback, _ = app.dispatch("audit-sample-read", {"window_key": "2026-11"})

    estimate_error_pp = abs(plan["anomaly_rate"] - full_rate) * 100
    checks = {
        "roster_size_is_quota": plan["base_sample_count"] == args.quota,
        "ids_unique": len(set(plan["sample_ids"])) == len(plan["sample_ids"]),
        "rerun_identical": rerun["sample_ids"] == plan["sample_ids"] and rerun["rerun"],
        "withdraw_covered": plan["coverage"]["withdraw"]["sampled"] > 0,
        "restore_covered": plan["coverage"]["restore"]["sampled"] > 0,
        "estimate_within_3pp": estimate_error_pp <= 3.0,
        "late_withdrawals_included": all(a["id"] in readback["sample_ids"] for a in late),
        "base_roster_unchanged_after_backfill": readback["base_sample_ids"] == plan["sample_ids"],
    }

    summary = {
        "population": len(actions),
        "quota": args.quota,
        "submit_ms": round(submit_ms, 1),
        "full_reconciliation_rate": round(full_rate, 4),
        "sample_estimate_rate": round(plan["anomaly_rate"], 4),
        "estimate_error_pp": round(estimate_error_pp, 2),
        "withdraw_sampled": plan["coverage"]["withdraw"]["sampled"],
        "restore_sampled": plan["coverage"]["restore"]["sampled"],
        "backfill_admitted": backfill["backfill"]["late_admitted"],
        "roster_after_backfill": readback["sampled_count"],
        "checks": checks,
        "all_checks_passed": all(checks.values()),
        "sample_ids_preview": plan["sample_ids"][:10],
        "backfill_disposition": backfill["backfill"]["disposition"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if directory is not None:
        directory.cleanup()
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
