"""Shared workflow contract/package helpers for presentation harnesses."""
from __future__ import annotations

from typing import Any

from control import workflow_packages


def transformation_yaml(*, domain: str, transform_version: str, purpose: str,
                        target: str | None = None) -> str:
    lines = [
        f"version: {transform_version}",
        f"domain: {domain}",
        f"purpose: {purpose}",
    ]
    if target:
        lines.append(f"target: {target}")
    lines.extend([
        "mapping:",
        "  mode: deterministic workflow transformation",
        "audit:",
        "  lineage: output_link plus input_edges",
        "  schema_validation: enforced before sink/quarantine where configured",
    ])
    return "\n".join(lines) + "\n"


def register_contract(
    conn,
    *,
    package_name: str,
    domain: str,
    version: str,
    description: str,
    workflow_run_ids: list[str],
    datasets: list[str],
    business_key: list[str],
    transformation_yamls: dict[str, str],
    commit: bool = True,
) -> str:
    canonical_package: dict[str, Any] = {
        "package_name": package_name,
        "version": version,
        "domain": domain,
        "description": description,
        "workflow_run_ids": workflow_run_ids,
        "datasets": datasets,
        "business_key": business_key,
        "transformation_yamls": transformation_yamls,
    }
    ol_json = {
        "format": "ol",
        "version": "1.0",
        "workflow": package_name,
        "domain": domain,
        "nodes": [{"id": dataset, "type": "dataset"} for dataset in datasets],
        "edges": [
            {"id": transform_version, "type": "transformation"}
            for transform_version in transformation_yamls
        ],
    }
    package_version_id = workflow_packages.upsert_version(
        conn,
        package_name=package_name,
        domain=domain,
        version=version,
        canonical_package=canonical_package,
        ol_json=ol_json,
        status="active",
        description=description,
        approved_by="ods-demo",
        commit=False,
    )
    workflow_packages.bind_workflow_runs(
        conn,
        workflow_run_ids=workflow_run_ids,
        package_version_id=package_version_id,
        commit=False,
    )
    if commit:
        conn.commit()
    return package_version_id
