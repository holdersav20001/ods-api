"""FastAPI facade over the ODS control-plane contract."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import date
import hashlib
import json
from typing import Any, Generator, Literal

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import BaseModel, Field
from psycopg.types.json import Jsonb

from control import dlq, lineage, recon, runs, visibility
from control.db import connect
from dashboard.server import (
    build_evidence_export_bundle,
    build_evidence_pack,
    build_live_snapshot,
    register_evidence_export_artifact,
    render_evidence_report_html,
)

app = FastAPI(
    title="ODS Control Plane API",
    version="0.1.0",
    description="HTTP facade over the ODS Postgres control-plane contract.",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://127.0.0.1:8110",
        "http://localhost:8110",
    ],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(HTTPException)
async def http_error_handler(_request: Request, exc: HTTPException) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error": {
                "code": "http_error",
                "message": str(exc.detail),
                "details": {},
            }
        },
    )


@app.exception_handler(RequestValidationError)
async def validation_error_handler(_request: Request, exc: RequestValidationError) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "code": "validation_error",
                "message": "Request validation failed",
                "details": {"errors": exc.errors()},
            }
        },
    )


class OrchestratorIdentity(BaseModel):
    type: str | None = None
    dag_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    try_number: int | None = None
    map_index: int | None = None
    url: str | None = None
    payload: dict[str, Any] | None = None


class AdditionalInfoMixin(BaseModel):
    additional_info: dict[str, Any] = Field(default_factory=dict)


class RegisterFileRequest(AdditionalInfoMixin):
    s3_raw_path: str
    file_md5: str
    business_date: date
    domain: str
    dataset: str
    idempotency_key: str | None = None


class StartRunRequest(AdditionalInfoMixin):
    workflow_run_id: str
    pipeline_type: str
    domain: str
    dataset: str
    business_date: date
    trigger_type: str
    file_id: str | None = None
    replay_of_run_id: str | None = None
    orchestrator: OrchestratorIdentity | dict[str, Any] | None = None
    idempotency_key: str | None = None


class PatchRunRequest(AdditionalInfoMixin):
    status: str | None = None
    record_count_in: int | None = None
    record_count_out: int | None = None
    error: str | None = None


class FinishRunRequest(AdditionalInfoMixin):
    status: Literal["succeeded", "failed"]
    record_count_out: int | None = None


class StartStageRequest(AdditionalInfoMixin):
    stage: str
    attempt: int = 1


class FinishStageRequest(AdditionalInfoMixin):
    status: Literal["succeeded", "failed"]
    record_count_in: int | None = None
    record_count_out: int | None = None
    metrics: dict[str, Any] | None = None


class InputEdgeRequest(AdditionalInfoMixin):
    edge_type: str
    upstream_output_link_id: str | None = None
    upstream_run_id: str | None = None
    source_file_id: str | None = None
    input_slot: str | None = None
    source_ref: dict[str, Any] | None = None
    record_count: int


class WriteOutputRequest(AdditionalInfoMixin):
    consumer_run_id: str
    edge_type: str
    target_ref: dict[str, Any]
    record_count: int
    inputs: list[InputEdgeRequest] = Field(min_length=1)
    sink_type: str | None = None
    transform_version: str | None = None
    idempotency_key: str | None = None


class WriteTargetRequest(WriteOutputRequest):
    rows: list[dict[str, Any]] = Field(min_length=1)
    source_file_id: str | None = None


class ReconcileSinkLinkRequest(AdditionalInfoMixin):
    lineage_link_id: str | None = None
    output_link_id: str | None = None
    source_count: int


class ReconcileWorkflowRequest(AdditionalInfoMixin):
    workflow_run_id: str
    source_datasets: list[str] | None = None
    leaf_target: str | None = None


class ActivateVisibilityRequest(AdditionalInfoMixin):
    domain: str
    dataset: str
    business_date: date
    sink_type: str
    target_name: str
    file_id: str | None = None
    output_link_id: str
    producer_run_id: str
    workflow_run_id: str
    replacement_scope: str = "slice"
    replacement_key: str | None = None
    reason: str | None = None
    supersede: bool = True
    idempotency_key: str | None = None


class QuarantineRequest(AdditionalInfoMixin):
    run_id: str
    stage: str
    reason: str
    source_file_id: str
    source_ref: dict[str, Any]
    payload_ref: str
    record_count: int
    failed_payload: dict[str, Any] | list[dict[str, Any]] | None = None
    idempotency_key: str | None = None


class ResolveDlqRequest(AdditionalInfoMixin):
    status: Literal["open", "under_review", "corrected", "replayed", "resolved", "rejected"]
    resolved_by_run_id: str | None = None
    resolved_by_output_link_id: str | None = None


class OpenLineageDataset(BaseModel):
    namespace: str | None = None
    name: str
    facets: dict[str, Any] | None = None


class OpenLineageEvent(BaseModel):
    eventType: Literal["START", "COMPLETE", "FAIL", "ABORT", "OTHER"] | str
    eventTime: str | None = None
    run: dict[str, Any]
    job: dict[str, Any]
    inputs: list[OpenLineageDataset] = Field(default_factory=list)
    outputs: list[OpenLineageDataset] = Field(default_factory=list)
    producer: str | None = None
    schemaURL: str | None = None
    idempotency_key: str | None = None
    additional_info: dict[str, Any] = Field(default_factory=dict)


class IdResponse(BaseModel):
    id: str


class StageStartedResponse(BaseModel):
    stage_log_id: str


def get_conn() -> Generator[Any, None, None]:
    conn = connect()
    conn.autocommit = False
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def transaction(conn: Any):
    try:
        yield
    except HTTPException:
        conn.rollback()
        raise
    except Exception as exc:
        conn.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    else:
        conn.commit()


def model_dict(model: BaseModel) -> dict[str, Any]:
    return model.model_dump(mode="json", exclude_none=True)


def canonical_hash(value: Any) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def idempotency_key(payload: Any) -> str | None:
    return getattr(payload, "idempotency_key", None)


def begin_idempotency(conn: Any, *, key: str | None, operation: str, request_body: dict[str, Any]) -> dict[str, Any] | None:
    if not key:
        return None
    request_hash = canonical_hash({"operation": operation, "body": request_body})
    inserted = conn.execute(
        """
        INSERT INTO cp.api_idempotency_log(idempotency_key, operation, request_hash, request_body, status)
        VALUES (%s,%s,%s,%s,'processing')
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING idempotency_key
        """,
        [key, operation, request_hash, Jsonb(request_body)],
    ).fetchone()
    if inserted:
        return None
    existing = conn.execute(
        """
        SELECT request_hash, response_body, status
        FROM cp.api_idempotency_log
        WHERE idempotency_key = %s
        """,
        [key],
    ).fetchone()
    if existing is None:
        raise HTTPException(status_code=409, detail="idempotency key conflict")
    existing_hash, response_body, status = existing
    if existing_hash != request_hash:
        raise HTTPException(status_code=409, detail="idempotency key reused with a different request body")
    if status != "completed" or response_body is None:
        raise HTTPException(status_code=409, detail="idempotency key is already processing")
    return response_body


def finish_idempotency(conn: Any, *, key: str | None, response_body: dict[str, Any]) -> None:
    if not key:
        return
    conn.execute(
        """
        UPDATE cp.api_idempotency_log
        SET status = 'completed',
            response_body = %s,
            completed_at = now()
        WHERE idempotency_key = %s
        """,
        [Jsonb(response_body), key],
    )


def idempotent_response(conn: Any, payload: BaseModel, operation: str) -> dict[str, Any] | None:
    return begin_idempotency(
        conn,
        key=idempotency_key(payload),
        operation=operation,
        request_body=model_dict(payload),
    )


def inputs_payload(inputs: list[InputEdgeRequest]) -> list[dict[str, Any]]:
    payloads = []
    for item in inputs:
        payload = model_dict(item)
        payload.pop("additional_info", None)
        payloads.append(payload)
    return payloads


def merge_additional_info(conn: Any, table: str, id_column: str, id_value: Any, additional_info: dict[str, Any]) -> None:
    if not additional_info:
        return
    allowed = {
        ("file_catalogue", "file_id"),
        ("run_log", "run_id"),
        ("run_stage_log", "stage_log_id"),
        ("lineage_link", "lineage_link_id"),
        ("dlq", "dlq_id"),
    }
    if (table, id_column) not in allowed:
        raise ValueError(f"unsupported additional_info target cp.{table}.{id_column}")
    conn.execute(
        f"UPDATE cp.{table} SET additional_info = additional_info || %s WHERE {id_column} = %s",
        [Jsonb(additional_info), id_value],
    )


def rows_to_dicts(cursor: Any) -> list[dict[str, Any]]:
    columns = [column.name for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def query_rows(conn: Any, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    cursor = conn.execute(sql, params or [])
    return rows_to_dicts(cursor)


def query_one_row(conn: Any, sql: str, params: list[Any] | None = None) -> dict[str, Any] | None:
    cursor = conn.execute(sql, params or [])
    row = cursor.fetchone()
    if row is None:
        return None
    columns = [column.name for column in cursor.description]
    return dict(zip(columns, row))


def query_json(conn: Any, sql: str, params: list[Any] | None = None) -> Any:
    return conn.execute(sql, params or []).fetchone()[0]


def uuid_array(values: list[str] | None) -> list[str] | None:
    return values or None


@app.get("/health")
def health() -> dict[str, str | bool]:
    return {"ok": True, "service": "ods-control-plane-api"}


@app.get("/api/health")
def dashboard_health() -> dict[str, str | bool]:
    return {"ok": True, "source": "fastapi-postgres", "service": "ods-control-plane-api"}


@app.post("/files/register", response_model=IdResponse)
def register_file(payload: RegisterFileRequest, conn: Any = Depends(get_conn)) -> IdResponse:
    with transaction(conn):
        cached = idempotent_response(conn, payload, "files.register")
        if cached is not None:
            return IdResponse(**cached)
        file_id = runs.register_file(
            conn,
            s3_raw_path=payload.s3_raw_path,
            file_md5=payload.file_md5,
            business_date=payload.business_date,
            domain=payload.domain,
            dataset=payload.dataset,
            commit=False,
        )
        merge_additional_info(conn, "file_catalogue", "file_id", file_id, payload.additional_info)
        finish_idempotency(conn, key=payload.idempotency_key, response_body={"id": file_id})
    return IdResponse(id=file_id)


@app.post("/runs/start", response_model=IdResponse)
def start_run(payload: StartRunRequest, conn: Any = Depends(get_conn)) -> IdResponse:
    orchestrator = payload.orchestrator
    if isinstance(orchestrator, BaseModel):
        orchestrator = model_dict(orchestrator)
    with transaction(conn):
        cached = idempotent_response(conn, payload, "runs.start")
        if cached is not None:
            return IdResponse(**cached)
        run_id = runs.start(
            conn,
            workflow_run_id=payload.workflow_run_id,
            pipeline_type=payload.pipeline_type,
            domain=payload.domain,
            dataset=payload.dataset,
            business_date=payload.business_date,
            trigger_type=payload.trigger_type,
            file_id=payload.file_id,
            replay_of_run_id=payload.replay_of_run_id,
            orchestrator=orchestrator,
            commit=False,
        )
        merge_additional_info(conn, "run_log", "run_id", run_id, payload.additional_info)
        finish_idempotency(conn, key=payload.idempotency_key, response_body={"id": run_id})
    return IdResponse(id=run_id)


@app.patch("/runs/{run_id}")
def patch_run(run_id: str, payload: PatchRunRequest, conn: Any = Depends(get_conn)) -> dict[str, str]:
    with transaction(conn):
        runs.patch(
            conn,
            run_id,
            status=payload.status,
            record_count_in=payload.record_count_in,
            record_count_out=payload.record_count_out,
            error=payload.error,
            commit=False,
        )
        merge_additional_info(conn, "run_log", "run_id", run_id, payload.additional_info)
    return {"status": "ok"}


@app.post("/runs/{run_id}/finish")
def finish_run(run_id: str, payload: FinishRunRequest, conn: Any = Depends(get_conn)) -> dict[str, str]:
    with transaction(conn):
        runs.finalise(
            conn,
            run_id,
            status=payload.status,
            record_count_out=payload.record_count_out,
            commit=False,
        )
        merge_additional_info(conn, "run_log", "run_id", run_id, payload.additional_info)
    return {"status": "ok"}


@app.post("/runs/{run_id}/stages/start", response_model=StageStartedResponse)
def start_stage(run_id: str, payload: StartStageRequest, conn: Any = Depends(get_conn)) -> StageStartedResponse:
    with transaction(conn):
        stage_log_id = conn.execute(
            "SELECT cp.start_stage(%s,%s,%s)",
            [run_id, payload.stage, payload.attempt],
        ).fetchone()[0]
        merge_additional_info(conn, "run_stage_log", "stage_log_id", stage_log_id, payload.additional_info)
    return StageStartedResponse(stage_log_id=str(stage_log_id))


@app.post("/runs/{run_id}/stages/{stage_log_id}/finish")
def finish_stage(
    run_id: str,
    stage_log_id: str,
    payload: FinishStageRequest,
    conn: Any = Depends(get_conn),
) -> dict[str, str]:
    del run_id
    with transaction(conn):
        conn.execute(
            "SELECT cp.finish_stage(%s,%s,%s,%s,%s)",
            [
                stage_log_id,
                payload.status,
                payload.record_count_in,
                payload.record_count_out,
                Jsonb(payload.metrics) if payload.metrics is not None else None,
            ],
        )
        merge_additional_info(conn, "run_stage_log", "stage_log_id", stage_log_id, payload.additional_info)
    return {"status": "ok"}


@app.post("/outputs", response_model=IdResponse)
def write_output(payload: WriteOutputRequest, conn: Any = Depends(get_conn)) -> IdResponse:
    with transaction(conn):
        cached = idempotent_response(conn, payload, "outputs.write")
        if cached is not None:
            return IdResponse(**cached)
        output_link_id = lineage.write_output_link(
            conn,
            consumer_run_id=payload.consumer_run_id,
            edge_type=payload.edge_type,
            target_ref=payload.target_ref,
            record_count=payload.record_count,
            inputs=inputs_payload(payload.inputs),
            sink_type=payload.sink_type,
            transform_version=payload.transform_version,
            commit=False,
        )
        merge_additional_info(conn, "lineage_link", "lineage_link_id", output_link_id, payload.additional_info)
        finish_idempotency(conn, key=payload.idempotency_key, response_body={"id": output_link_id})
    return IdResponse(id=output_link_id)


@app.post("/targets/{schema}/{table}/write", response_model=IdResponse)
def write_target(
    schema: str,
    table: str,
    payload: WriteTargetRequest,
    conn: Any = Depends(get_conn),
) -> IdResponse:
    expected_path = f"postgres://{schema}/{table}"
    target_path = str(payload.target_ref.get("path", ""))
    if target_path and target_path != expected_path:
        raise HTTPException(
            status_code=422,
            detail=f"target_ref.path must match route target {expected_path}",
        )
    target_ref = {**payload.target_ref, "path": expected_path}
    with transaction(conn):
        cached = idempotent_response(conn, payload, f"targets.write.{schema}.{table}")
        if cached is not None:
            return IdResponse(**cached)
        output_link_id = lineage.write_output_then_rows(
            conn,
            consumer_run_id=payload.consumer_run_id,
            edge_type=payload.edge_type,
            target_ref=target_ref,
            record_count=payload.record_count,
            inputs=inputs_payload(payload.inputs),
            rows=payload.rows,
            sink_type=payload.sink_type,
            transform_version=payload.transform_version,
            source_file_id=payload.source_file_id,
            commit=False,
        )
        merge_additional_info(conn, "lineage_link", "lineage_link_id", output_link_id, payload.additional_info)
        finish_idempotency(conn, key=payload.idempotency_key, response_body={"id": output_link_id})
    return IdResponse(id=output_link_id)


@app.post("/reconciliation/sink-link")
def reconcile_sink_link(payload: ReconcileSinkLinkRequest, conn: Any = Depends(get_conn)) -> dict[str, str]:
    output_link_id = payload.output_link_id or payload.lineage_link_id
    if not output_link_id:
        raise HTTPException(status_code=422, detail="output_link_id is required")
    with transaction(conn):
        recon.reconcile_sink_link(
            conn,
            lineage_link_id=output_link_id,
            source_count=payload.source_count,
            commit=False,
        )
    return {"status": "ok"}


@app.post("/reconciliation/workflow")
def reconcile_workflow(payload: ReconcileWorkflowRequest, conn: Any = Depends(get_conn)) -> dict[str, str]:
    with transaction(conn):
        recon.reconcile_workflow(
            conn,
            workflow_run_id=payload.workflow_run_id,
            source_datasets=payload.source_datasets,
            leaf_target=payload.leaf_target,
            commit=False,
        )
    return {"status": "ok"}


@app.post("/target-visibility/activate", response_model=IdResponse)
def activate_visibility(payload: ActivateVisibilityRequest, conn: Any = Depends(get_conn)) -> IdResponse:
    with transaction(conn):
        cached = idempotent_response(conn, payload, "target-visibility.activate")
        if cached is not None:
            return IdResponse(**cached)
        visibility_id = visibility.activate(
            conn,
            domain=payload.domain,
            dataset=payload.dataset,
            business_date=payload.business_date,
            sink_type=payload.sink_type,
            target_name=payload.target_name,
            file_id=payload.file_id,
            output_link_id=payload.output_link_id,
            producer_run_id=payload.producer_run_id,
            workflow_run_id=payload.workflow_run_id,
            replacement_scope=payload.replacement_scope,
            replacement_key=payload.replacement_key,
            reason=payload.reason,
            supersede=payload.supersede,
            commit=False,
        )
        finish_idempotency(conn, key=payload.idempotency_key, response_body={"id": visibility_id})
    return IdResponse(id=visibility_id)


@app.post("/dlq/quarantine", response_model=IdResponse)
def quarantine_dlq(payload: QuarantineRequest, conn: Any = Depends(get_conn)) -> IdResponse:
    with transaction(conn):
        cached = idempotent_response(conn, payload, "dlq.quarantine")
        if cached is not None:
            return IdResponse(**cached)
        dlq_id = dlq.quarantine(
            conn,
            run_id=payload.run_id,
            stage=payload.stage,
            reason=payload.reason,
            source_ref=payload.source_ref,
            payload_ref=payload.payload_ref,
            record_count=payload.record_count,
            failed_payload=payload.failed_payload,
            source_file_id=payload.source_file_id,
            commit=False,
        )
        merge_additional_info(conn, "dlq", "dlq_id", dlq_id, payload.additional_info)
        finish_idempotency(conn, key=payload.idempotency_key, response_body={"id": dlq_id})
    return IdResponse(id=dlq_id)


@app.post("/dlq/{dlq_id}/resolve")
def resolve_dlq(dlq_id: str, payload: ResolveDlqRequest, conn: Any = Depends(get_conn)) -> dict[str, str]:
    with transaction(conn):
        dlq.resolve(
            conn,
            dlq_id=dlq_id,
            status=payload.status,
            resolved_by_run_id=payload.resolved_by_run_id,
            resolved_by_output_link_id=payload.resolved_by_output_link_id,
            commit=False,
        )
        merge_additional_info(conn, "dlq", "dlq_id", dlq_id, payload.additional_info)
    return {"status": "ok"}


@app.get("/workflows")
def list_workflows(
    status: Literal["running", "failed", "finished", "mixed"] | None = None,
    business_date: date | None = None,
    dataset: str | None = None,
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    conn: Any = Depends(get_conn),
) -> dict[str, Any]:
    sql = """
        SELECT *
        FROM cp.dashboard_workflows()
        WHERE (%s::date IS NULL OR business_date = %s::date)
          AND (%s::text IS NULL OR %s::text = ANY(datasets))
          AND (
              %s::text IS NULL
              OR (%s::text = 'running' AND running_count > 0)
              OR (%s::text = 'failed' AND failed_count > 0)
              OR (%s::text = 'finished' AND running_count = 0 AND failed_count = 0 AND succeeded_count = run_count)
              OR (%s::text = 'mixed' AND NOT (
                    running_count > 0 OR failed_count > 0 OR
                    (running_count = 0 AND failed_count = 0 AND succeeded_count = run_count)
              ))
          )
        ORDER BY first_started_at DESC, workflow_run_id
        LIMIT %s OFFSET %s
    """
    rows = query_rows(
        conn,
        sql,
        [business_date, business_date, dataset, dataset, status, status, status, status, status, limit, offset],
    )
    return {"items": rows, "limit": limit, "offset": offset}


@app.get("/workflows/{workflow_run_id}")
def workflow_detail(workflow_run_id: str, conn: Any = Depends(get_conn)) -> Any:
    return query_json(conn, "SELECT cp.dashboard_workflow_detail(%s)", [workflow_run_id])


@app.get("/workflows/{workflow_run_id}/diagnostics")
def workflow_diagnostics(
    workflow_run_id: str,
    target_table: str | None = None,
    conn: Any = Depends(get_conn),
) -> list[dict[str, Any]]:
    return query_rows(conn, "SELECT * FROM cp.developer_diagnostics(%s,%s)", [workflow_run_id, target_table])


@app.get("/outputs/{output_link_id}/trace")
def output_trace(output_link_id: str, conn: Any = Depends(get_conn)) -> list[dict[str, Any]]:
    return query_rows(conn, "SELECT * FROM cp.dashboard_output_trace(%s)", [output_link_id])


@app.get("/files/{file_id}/impact")
def file_impact(file_id: str, conn: Any = Depends(get_conn)) -> list[dict[str, Any]]:
    return query_rows(conn, "SELECT * FROM cp.dashboard_file_impact(%s)", [file_id])


@app.get("/targets/{schema}/{table}/rows/{row_id}/trace")
def target_row_trace(schema: str, table: str, row_id: int, conn: Any = Depends(get_conn)) -> list[dict[str, Any]]:
    return query_rows(conn, "SELECT * FROM cp.dashboard_target_row_trace(%s,%s,%s)", [schema, table, row_id])


@app.get("/airflow/runs/{dag_run_id}")
def airflow_lookup(
    dag_run_id: str,
    dag_id: str | None = None,
    conn: Any = Depends(get_conn),
) -> list[dict[str, Any]]:
    return query_rows(conn, "SELECT * FROM cp.dashboard_airflow_lookup(%s,%s)", [dag_id, dag_run_id])


@app.get("/api/snapshot")
def dashboard_snapshot(domain: str | None = None) -> dict[str, Any]:
    return build_live_snapshot(domain)


@app.get("/api/evidence")
def dashboard_evidence(schema: str = "ods", table: str = "", row_id: int | None = None) -> dict[str, Any]:
    if not table or row_id is None:
        raise HTTPException(status_code=422, detail="table and row_id are required")
    try:
        return build_evidence_pack(schema, table, row_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/evidence-report")
def dashboard_evidence_report(schema: str = "ods", table: str = "", row_id: int | None = None) -> HTMLResponse:
    if not table or row_id is None:
        raise HTTPException(status_code=422, detail="table and row_id are required")
    try:
        evidence = build_evidence_pack(schema, table, row_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return HTMLResponse(render_evidence_report_html(evidence))


@app.get("/api/evidence-export")
def dashboard_evidence_export(schema: str = "ods", table: str = "", row_id: int | None = None) -> Response:
    if not table or row_id is None:
        raise HTTPException(status_code=422, detail="table and row_id are required")
    try:
        with connect() as conn:
            evidence = build_evidence_pack(schema, table, row_id, conn=conn)
            bundle, filename = build_evidence_export_bundle(evidence)
            register_evidence_export_artifact(conn, evidence, bundle, filename)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return Response(
        content=bundle,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/workflows/{workflow_run_id}/openlineage")
def workflow_openlineage_export(workflow_run_id: str, conn: Any = Depends(get_conn)) -> dict[str, Any]:
    workflow = query_json(conn, "SELECT cp.dashboard_workflow_detail(%s)", [workflow_run_id])
    if not workflow:
        raise HTTPException(status_code=404, detail="workflow not found")
    events = []
    for run in workflow.get("runs", []):
        job_name = f"{run.get('domain')}.{run.get('dataset')}.{run.get('pipeline_type')}"
        namespace = run.get("orchestrator_type") or "ods"
        run_id = run.get("run_id")
        facets = {
            "ods_run": {
                "_producer": "ods-control-plane-api",
                "workflow_run_id": workflow_run_id,
                "status": run.get("status"),
                "business_date": run.get("business_date"),
                "trigger_type": run.get("trigger_type"),
                "orchestrator": {
                    "type": run.get("orchestrator_type"),
                    "dag_id": run.get("orchestrator_dag_id"),
                    "run_id": run.get("orchestrator_run_id"),
                    "task_id": run.get("orchestrator_task_id"),
                    "try_number": run.get("orchestrator_try_number"),
                    "map_index": run.get("orchestrator_map_index"),
                    "url": run.get("orchestrator_url"),
                    "payload": run.get("orchestrator_payload"),
                },
            }
        }
        event_type = "COMPLETE" if run.get("status") == "succeeded" else "FAIL" if run.get("status") == "failed" else "START"
        events.append({
            "eventType": event_type,
            "eventTime": run.get("finished_at") or run.get("started_at"),
            "producer": "ods-control-plane-api",
            "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json",
            "run": {"runId": run_id, "facets": facets},
            "job": {"namespace": namespace, "name": job_name},
            "inputs": [
                {
                    "namespace": "ods",
                    "name": item.get("source_ref", {}).get("path") or item.get("source_file_id") or item.get("upstream_output_link_id"),
                    "facets": {"ods_input": item},
                }
                for item in run.get("inputs", [])
            ],
            "outputs": [
                {
                    "namespace": "ods",
                    "name": (item.get("target_ref") or {}).get("path") or item.get("output_link_id"),
                    "facets": {"ods_output": item},
                }
                for item in run.get("outputs", [])
            ],
        })
    return {
        "workflow_run_id": workflow_run_id,
        "producer": "ods-control-plane-api",
        "events": events,
    }


@app.post("/events/openlineage")
def ingest_openlineage_event(payload: OpenLineageEvent, conn: Any = Depends(get_conn)) -> dict[str, Any]:
    job = payload.job or {}
    run_payload = payload.run or {}
    facets = run_payload.get("facets") or {}
    ods_facet = facets.get("ods_run") or facets.get("ods") or {}
    workflow_run_id = (
        ods_facet.get("workflow_run_id")
        or run_payload.get("runId")
        or run_payload.get("run_id")
    )
    if not workflow_run_id:
        raise HTTPException(status_code=422, detail="OpenLineage event requires run.runId or ods_run.workflow_run_id")
    namespace = job.get("namespace") or "openlineage"
    job_name = job.get("name") or "unknown"
    job_parts = str(job_name).split(".")
    domain = ods_facet.get("domain") or (job_parts[0] if len(job_parts) > 0 else namespace)
    dataset = ods_facet.get("dataset") or (job_parts[1] if len(job_parts) > 1 else job_name)
    pipeline_type = ods_facet.get("pipeline_type") or (job_parts[2] if len(job_parts) > 2 else "openlineage")
    business_date = ods_facet.get("business_date") or date.today().isoformat()
    orchestrator = {
        "type": "openlineage",
        "dag_id": namespace,
        "run_id": run_payload.get("runId"),
        "task_id": job_name,
        "payload": model_dict(payload),
    }
    with transaction(conn):
        cached = idempotent_response(conn, payload, "events.openlineage")
        if cached is not None:
            return cached
        run_id = runs.start(
            conn,
            workflow_run_id=workflow_run_id,
            pipeline_type=pipeline_type,
            domain=domain,
            dataset=dataset,
            business_date=business_date,
            trigger_type="openlineage",
            orchestrator=orchestrator,
            commit=False,
        )
        merge_additional_info(
            conn,
            "run_log",
            "run_id",
            run_id,
            {"openlineage": payload.additional_info or {}, "producer": payload.producer},
        )
        event_type = payload.eventType.upper()
        if event_type in {"COMPLETE", "FAIL", "ABORT"}:
            status = "succeeded" if event_type == "COMPLETE" else "failed"
            runs.finalise(conn, run_id, status=status, commit=False)
        response = {
            "status": "accepted",
            "workflow_run_id": str(workflow_run_id),
            "run_id": run_id,
            "mapped_event_type": event_type,
        }
        finish_idempotency(conn, key=payload.idempotency_key, response_body=response)
    return response


@app.get("/workflow-packages")
def list_workflow_packages(
    package_name: str | None = None,
    domain: str | None = None,
    status: Literal["draft", "approved", "active", "retired"] | None = None,
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    conn: Any = Depends(get_conn),
) -> dict[str, Any]:
    rows = query_rows(
        conn,
        """
        SELECT wp.workflow_package_id::text,
               wp.package_name,
               wp.domain,
               wp.description,
               wpv.workflow_package_version_id::text,
               wpv.version,
               wpv.status,
               wpv.package_hash,
               wpv.ol_hash,
               wpv.approved_by,
               wpv.approved_at::text,
               wpv.activated_at::text,
               wpv.retired_at::text,
               wpv.created_at::text
        FROM cp.workflow_package wp
        JOIN cp.workflow_package_version wpv
          ON wpv.workflow_package_id = wp.workflow_package_id
        WHERE (%s::text IS NULL OR wp.package_name = %s::text)
          AND (%s::text IS NULL OR wp.domain = %s::text)
          AND (%s::text IS NULL OR wpv.status = %s::text)
        ORDER BY wp.package_name, wpv.created_at DESC
        LIMIT %s OFFSET %s
        """,
        [package_name, package_name, domain, domain, status, status, limit, offset],
    )
    return {"items": rows, "limit": limit, "offset": offset}


@app.get("/workflow-packages/{workflow_package_version_id}")
def workflow_package_detail(workflow_package_version_id: str, conn: Any = Depends(get_conn)) -> dict[str, Any]:
    row = query_one_row(
        conn,
        """
        SELECT wp.workflow_package_id::text,
               wp.package_name,
               wp.domain,
               wp.description,
               wp.created_at::text AS package_created_at,
               wpv.workflow_package_version_id::text,
               wpv.version,
               wpv.status,
               wpv.canonical_package,
               wpv.ol_json,
               wpv.package_hash,
               wpv.ol_hash,
               wpv.approved_by,
               wpv.approved_at::text,
               wpv.activated_at::text,
               wpv.retired_at::text,
               wpv.created_at::text AS version_created_at
        FROM cp.workflow_package wp
        JOIN cp.workflow_package_version wpv
          ON wpv.workflow_package_id = wp.workflow_package_id
        WHERE wpv.workflow_package_version_id = %s
        """,
        [workflow_package_version_id],
    )
    if row is None:
        raise HTTPException(status_code=404, detail="workflow package version not found")
    return row


@app.get("/artifacts")
def list_artifacts(
    workflow_run_id: list[str] | None = Query(default=None),
    run_id: list[str] | None = Query(default=None),
    output_link_id: list[str] | None = Query(default=None),
    file_id: list[str] | None = Query(default=None),
    workflow_package_version_id: list[str] | None = Query(default=None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    conn: Any = Depends(get_conn),
) -> dict[str, Any]:
    if not any([workflow_run_id, run_id, output_link_id, file_id, workflow_package_version_id]):
        rows = query_rows(
            conn,
            """
            SELECT artifact_id::text,
                   artifact_type,
                   artifact_role,
                   domain,
                   dataset,
                   business_date::text,
                   uri,
                   content_hash,
                   format,
                   storage_state,
                   workflow_run_id,
                   producer_run_id::text,
                   output_link_id::text,
                   source_file_id::text,
                   workflow_package_version_id::text,
                   metadata,
                   created_at::text,
                   updated_at::text
            FROM cp.artifact_catalogue
            ORDER BY created_at DESC, artifact_type, uri
            LIMIT %s OFFSET %s
            """,
            [limit, offset],
        )
        return {"items": rows, "limit": limit, "offset": offset}
    rows = query_rows(
        conn,
        "SELECT * FROM cp.dashboard_artifact_catalogue(%s,%s,%s,%s,%s)",
        [
            workflow_run_id or None,
            uuid_array(run_id),
            uuid_array(output_link_id),
            uuid_array(file_id),
            uuid_array(workflow_package_version_id),
        ],
    )
    return {"items": rows, "limit": limit, "offset": offset}


@app.get("/artifacts/{artifact_id}")
def artifact_detail(artifact_id: str, conn: Any = Depends(get_conn)) -> dict[str, Any]:
    rows = query_rows(conn, "SELECT * FROM cp.artifact_detail(%s)", [artifact_id])
    if not rows:
        raise HTTPException(status_code=404, detail="artifact not found")
    return rows[0]


@app.get("/evidence-bundles/export")
def export_evidence_bundle(
    workflow_run_id: str | None = None,
    output_link_id: str | None = None,
    target_schema: str | None = None,
    target_table: str | None = None,
    row_id: int | None = None,
    conn: Any = Depends(get_conn),
) -> Response:
    if not any([workflow_run_id, output_link_id, row_id is not None]):
        raise HTTPException(
            status_code=422,
            detail="provide workflow_run_id, output_link_id, or target row identifiers",
        )
    if row_id is not None and not (target_schema and target_table):
        raise HTTPException(status_code=422, detail="target_schema and target_table are required with row_id")

    if row_id is not None:
        try:
            evidence = build_evidence_pack(target_schema, target_table, row_id, conn=conn)
        except LookupError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        bundle, filename = build_evidence_export_bundle(evidence)
        with transaction(conn):
            register_evidence_export_artifact(conn, evidence, bundle, filename, commit=False)
        return Response(
            content=bundle,
            media_type="application/zip",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    evidence = {
        "workflow_run_id": workflow_run_id,
        "output_link_id": output_link_id,
        "workflow": query_json(conn, "SELECT cp.dashboard_workflow_detail(%s)", [workflow_run_id]) if workflow_run_id else None,
        "output_trace": query_rows(conn, "SELECT * FROM cp.dashboard_output_trace(%s)", [output_link_id]) if output_link_id else None,
        "artifacts": query_rows(
            conn,
            "SELECT * FROM cp.dashboard_artifact_catalogue(%s,%s,%s,%s,%s)",
            [([workflow_run_id] if workflow_run_id else None), None, ([output_link_id] if output_link_id else None), None, None],
        ),
    }
    body = json.dumps(evidence, indent=2, sort_keys=True, default=str).encode("utf-8")
    filename = f"ods-evidence-{workflow_run_id or output_link_id}.json"
    return Response(
        content=body,
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )
