"""Refresh dashboard snapshot JSON files from the live Postgres-backed model.

The static files are offline conveniences. Live Postgres remains the complete
application view; this script keeps the offline dropdown options in the same
modern shape as /api/snapshot, including workflow packages and audit status.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from dashboard.server import build_live_snapshot


SNAPSHOTS = {
    "sales": Path("dashboard/data/demo-workflow.json"),
    "insurance": Path("dashboard/data/policy-claims-workflow.json"),
    "insurance_dlq": Path("dashboard/data/policy-claims-dlq-workflow.json"),
}


def refresh_snapshots(domains: list[str] | None = None) -> list[dict[str, object]]:
    selected = domains or list(SNAPSHOTS)
    results = []
    for domain in selected:
        if domain not in SNAPSHOTS:
            raise ValueError(f"unknown snapshot domain: {domain}")
        path = SNAPSHOTS[domain]
        snapshot = build_live_snapshot(domain)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(snapshot, indent=2), encoding="utf-8")
        results.append({
            "domain": domain,
            "path": str(path),
            "executions": len(snapshot.get("executions", [])),
            "runs": len(snapshot.get("runs", [])),
            "links": len(snapshot.get("links", [])),
            "workflow_packages": len(snapshot.get("workflow_packages", [])),
            "package_diagnostics": len(snapshot.get("package_diagnostics", [])),
        })
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Refresh dashboard static snapshots from live Postgres.")
    parser.add_argument(
        "domains",
        nargs="*",
        choices=sorted(SNAPSHOTS),
        help="Optional subset of domains to refresh.",
    )
    args = parser.parse_args()
    for result in refresh_snapshots(args.domains or None):
        print(result)


if __name__ == "__main__":
    main()
