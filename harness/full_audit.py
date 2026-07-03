"""Full production-style audit for the ODS core.

This is intentionally live-Postgres-first and does not refresh dashboard
snapshots.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

from dashboard.server import build_live_snapshot


ROOT = Path(__file__).resolve().parents[1]


def run_step(args: list[str]) -> None:
    print(f">> {' '.join(args)}", flush=True)
    subprocess.run(args, cwd=ROOT, check=True)


def assert_clean_snapshot() -> dict[str, object]:
    snapshot = build_live_snapshot()
    audit_status = snapshot.get("audit_status", {})
    failures = {
        "unbound_run_count": audit_status.get("unbound_run_count", 0),
        "package_error_count": audit_status.get("package_error_count", 0),
        "package_diagnostic_count": audit_status.get("package_diagnostic_count", 0),
        "open_dlq_count": audit_status.get("open_dlq_count", 0),
    }
    non_zero = {key: value for key, value in failures.items() if value}
    summary = {
        "executions": len(snapshot.get("executions", [])),
        "runs": len(snapshot.get("runs", [])),
        "output_links": len(snapshot.get("links", [])),
        "workflow_contracts": len(snapshot.get("workflow_packages", [])),
        "artifacts": len(snapshot.get("artifacts", [])),
        "audit_status": audit_status,
    }
    print(json.dumps(summary, indent=2), flush=True)
    if non_zero:
        raise SystemExit(f"live Postgres diagnostics are not clean: {non_zero}")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run full ODS core audit.")
    parser.add_argument(
        "--skip-tests",
        action="store_true",
        help="Only rebuild/replay/diagnose live Postgres; do not run pytest.",
    )
    args = parser.parse_args()

    run_step([sys.executable, "-m", "db.apply", "--drop"])
    run_step([sys.executable, "-m", "harness.run_presentation_workflows"])
    assert_clean_snapshot()
    if not args.skip_tests:
        run_step([sys.executable, "-m", "pytest", "-q"])
    print("full audit passed", flush=True)


if __name__ == "__main__":
    main()
