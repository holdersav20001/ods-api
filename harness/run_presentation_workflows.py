"""Run all presentation workflows against live Postgres without writing snapshots."""
from __future__ import annotations

import json

from control.db import connect
from harness import (
    customer_transaction_workflow,
    policy_claims_dlq_workflow,
    policy_claims_workflow,
    silver_merge_workflow,
    true_merge_workflow,
)


def main() -> None:
    with connect() as conn:
        conn.autocommit = False
        customer_transaction_workflow.reset_demo_state(conn)
        policy_claims_workflow.reset_demo_state(conn)
        policy_claims_dlq_workflow.reset_demo_state(conn)
        true_merge_workflow.reset_state(conn)
        silver_merge_workflow.reset_state(conn)

        results = {
            "customer_transaction": customer_transaction_workflow.run_demo(conn, commit=False),
            "policy_claims": policy_claims_workflow.run_demo(conn, commit=False),
            "policy_claims_dlq": policy_claims_dlq_workflow.run_demo(conn, commit=False),
            "true_merge": true_merge_workflow.run_demo(conn, commit=False),
            "silver_merge": silver_merge_workflow.run_demo(conn, commit=False),
        }
        conn.commit()

    print(json.dumps({
        name: {
            "workflow_run_ids": [
                item["workflow_run_id"] for item in result.get("executions", [])
            ] or result.get("workflow_run_ids", []),
            "workflow_package_version_id": result.get("workflow_package_version_id"),
        }
        for name, result in results.items()
    }, indent=2))


if __name__ == "__main__":
    main()
