import datetime as dt

from fastapi.testclient import TestClient

from api import main


class FakeConn:
    def __init__(self):
        self.autocommit = True
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if sql.strip().startswith("UPDATE cp."):
            return FakeCursor(None)
        if "cp.start_stage" in sql:
            return FakeCursor("stage-1")
        if "cp.finish_stage" in sql:
            return FakeCursor(None)
        raise AssertionError(f"Unexpected SQL: {sql}")

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class FakeCursor:
    def __init__(self, value=None, rows=None, columns=None):
        self.value = value
        self.rows = rows or []
        self.description = [FakeColumn(name) for name in (columns or [])]

    def fetchone(self):
        if self.rows:
            return self.rows[0]
        return [self.value]

    def fetchall(self):
        return self.rows


class FakeColumn:
    def __init__(self, name):
        self.name = name


class EmptyCursor(FakeCursor):
    def fetchone(self):
        return None


class IdempotentConn(FakeConn):
    def __init__(self, cached=None):
        super().__init__()
        self.cached = cached
        self.inserted = cached is None

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "INSERT INTO cp.api_idempotency_log" in sql:
            return FakeCursor("idem-key") if self.inserted else EmptyCursor()
        if "SELECT request_hash, response_body, status" in sql:
            request_hash = params[1] if params and len(params) > 1 else None
            if self.cached:
                return FakeCursor(rows=[(self.cached["request_hash"], self.cached["response_body"], "completed")])
            return FakeCursor(rows=[(request_hash, None, "processing")])
        if "UPDATE cp.api_idempotency_log" in sql:
            return FakeCursor(None)
        return super().execute(sql, params)


def client_with_conn(conn):
    def override_conn():
        yield conn

    main.app.dependency_overrides[main.get_conn] = override_conn
    return TestClient(main.app)


def teardown_function():
    main.app.dependency_overrides.clear()


def test_health():
    client = TestClient(main.app)
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"ok": True, "service": "ods-control-plane-api"}


def test_register_file_calls_control_wrapper(monkeypatch):
    conn = FakeConn()
    calls = {}

    def fake_register_file(conn_arg, **kwargs):
        calls["conn"] = conn_arg
        calls["kwargs"] = kwargs
        return "file-1"

    monkeypatch.setattr(main.runs, "register_file", fake_register_file)
    client = client_with_conn(conn)
    response = client.post("/files/register", json={
        "s3_raw_path": "s3://raw/sales/orders/2026-06-05.json",
        "file_md5": "abc123",
        "business_date": "2026-06-05",
        "domain": "sales",
        "dataset": "orders",
        "additional_info": {"source": "partner-api"},
    })

    assert response.status_code == 200
    assert response.json() == {"id": "file-1"}
    assert calls["conn"] is conn
    assert calls["kwargs"] == {
        "s3_raw_path": "s3://raw/sales/orders/2026-06-05.json",
        "file_md5": "abc123",
        "business_date": dt.date(2026, 6, 5),
        "domain": "sales",
        "dataset": "orders",
        "commit": False,
    }
    assert conn.commits == 1
    assert conn.executed[-1][0].startswith("UPDATE cp.file_catalogue")


def test_start_run_passes_orchestrator(monkeypatch):
    conn = FakeConn()
    calls = {}

    def fake_start(conn_arg, **kwargs):
        calls["conn"] = conn_arg
        calls["kwargs"] = kwargs
        return "run-1"

    monkeypatch.setattr(main.runs, "start", fake_start)
    client = client_with_conn(conn)
    response = client.post("/runs/start", json={
        "workflow_run_id": "wf-1",
        "pipeline_type": "canonicalization",
        "domain": "insurance",
        "dataset": "claim",
        "business_date": "2026-06-05",
        "trigger_type": "airflow",
        "orchestrator": {
            "type": "airflow",
            "dag_id": "ods_claims",
            "run_id": "scheduled__2026-06-05",
        },
    })

    assert response.status_code == 200
    assert response.json() == {"id": "run-1"}
    assert calls["kwargs"]["orchestrator"] == {
        "type": "airflow",
        "dag_id": "ods_claims",
        "run_id": "scheduled__2026-06-05",
    }
    assert calls["kwargs"]["commit"] is False


def test_write_output_translates_request_to_control(monkeypatch):
    conn = FakeConn()
    calls = {}

    def fake_write_output_link(conn_arg, **kwargs):
        calls["conn"] = conn_arg
        calls["kwargs"] = kwargs
        return "output-1"

    monkeypatch.setattr(main.lineage, "write_output_link", fake_write_output_link)
    client = client_with_conn(conn)
    response = client.post("/outputs", json={
        "consumer_run_id": "run-1",
        "edge_type": "curated_to_canonical",
        "target_ref": {"path": "s3://silver/orders.parquet", "content_hash": "h1", "version": 1},
        "record_count": 3,
        "inputs": [{
            "edge_type": "raw_to_curated",
            "source_file_id": "file-1",
            "record_count": 3,
            "additional_info": {"ignored": "edge metadata not persisted yet"},
        }],
        "transform_version": "silver-v1",
    })

    assert response.status_code == 200
    assert response.json() == {"id": "output-1"}
    assert calls["kwargs"]["inputs"] == [{
        "edge_type": "raw_to_curated",
        "source_file_id": "file-1",
        "record_count": 3,
    }]
    assert calls["kwargs"]["transform_version"] == "silver-v1"
    assert calls["kwargs"]["commit"] is False


def test_target_write_enforces_route_target(monkeypatch):
    conn = FakeConn()
    calls = {}

    def fake_write_output_then_rows(conn_arg, **kwargs):
        calls["kwargs"] = kwargs
        return "output-2"

    monkeypatch.setattr(main.lineage, "write_output_then_rows", fake_write_output_then_rows)
    client = client_with_conn(conn)
    response = client.post("/targets/ods/orders/write", json={
        "consumer_run_id": "run-1",
        "edge_type": "canonical_to_sink",
        "target_ref": {"content_hash": "h2", "version": 1},
        "record_count": 1,
        "inputs": [{
            "edge_type": "canonical_to_sink",
            "upstream_output_link_id": "output-1",
            "record_count": 1,
        }],
        "rows": [{"order_id": "M100"}],
        "sink_type": "postgres",
    })

    assert response.status_code == 200
    assert response.json() == {"id": "output-2"}
    assert calls["kwargs"]["target_ref"]["path"] == "postgres://ods/orders"


def test_target_write_route_mismatch_returns_error_envelope(monkeypatch):
    conn = FakeConn()
    monkeypatch.setattr(main.lineage, "write_output_then_rows", lambda *args, **kwargs: "unused")
    client = client_with_conn(conn)
    response = client.post("/targets/ods/orders/write", json={
        "consumer_run_id": "run-1",
        "edge_type": "canonical_to_sink",
        "target_ref": {"path": "postgres://ods/other", "content_hash": "h2", "version": 1},
        "record_count": 1,
        "inputs": [{
            "edge_type": "canonical_to_sink",
            "upstream_output_link_id": "output-1",
            "record_count": 1,
        }],
        "rows": [{"order_id": "M100"}],
        "sink_type": "postgres",
    })

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "http_error"
    assert "postgres://ods/orders" in response.json()["error"]["message"]


def test_validation_errors_return_error_envelope():
    client = TestClient(main.app)
    response = client.post("/outputs", json={})

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
    assert response.json()["error"]["details"]["errors"]


def test_stage_endpoints_use_control_functions():
    conn = FakeConn()
    client = client_with_conn(conn)

    started = client.post("/runs/run-1/stages/start", json={"stage": "load"})
    assert started.status_code == 200
    assert started.json() == {"stage_log_id": "stage-1"}

    finished = client.post("/runs/run-1/stages/stage-1/finish", json={
        "status": "succeeded",
        "record_count_in": 3,
        "record_count_out": 3,
        "metrics": {"ok": True},
    })
    assert finished.status_code == 200
    assert finished.json() == {"status": "ok"}
    assert conn.commits == 2


def test_quarantine_requires_source_file_and_calls_control(monkeypatch):
    conn = FakeConn()
    calls = {}

    def fake_quarantine(conn_arg, **kwargs):
        calls["conn"] = conn_arg
        calls["kwargs"] = kwargs
        return "dlq-1"

    monkeypatch.setattr(main.dlq, "quarantine", fake_quarantine)
    client = client_with_conn(conn)
    response = client.post("/dlq/quarantine", json={
        "run_id": "run-1",
        "stage": "validate_schema",
        "reason": "missing policy_id",
        "source_file_id": "file-1",
        "source_ref": {"raw_path": "s3://raw/claims.json"},
        "payload_ref": "s3://dlq/claims/errors.json",
        "record_count": 1,
        "failed_payload": {"claim_id": "CL900"},
    })

    assert response.status_code == 200
    assert response.json() == {"id": "dlq-1"}
    assert calls["kwargs"]["source_file_id"] == "file-1"
    assert calls["kwargs"]["failed_payload"] == {"claim_id": "CL900"}
    assert calls["kwargs"]["commit"] is False


def test_resolve_dlq_calls_control(monkeypatch):
    conn = FakeConn()
    calls = {}

    def fake_resolve(conn_arg, **kwargs):
        calls["conn"] = conn_arg
        calls["kwargs"] = kwargs

    monkeypatch.setattr(main.dlq, "resolve", fake_resolve)
    client = client_with_conn(conn)
    response = client.post("/dlq/dlq-1/resolve", json={
        "status": "resolved",
        "resolved_by_run_id": "run-2",
        "resolved_by_output_link_id": "output-2",
    })

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert calls["kwargs"] == {
        "dlq_id": "dlq-1",
        "status": "resolved",
        "resolved_by_run_id": "run-2",
        "resolved_by_output_link_id": "output-2",
        "commit": False,
    }


def test_workflows_read_endpoint_uses_dashboard_function():
    class ReadConn(FakeConn):
        def execute(self, sql, params=None):
            self.executed.append((sql, params))
            return FakeCursor(
                rows=[("wf-1", "sales", 2, 2, 0, 0)],
                columns=["workflow_run_id", "domain", "run_count", "succeeded_count", "failed_count", "running_count"],
            )

    conn = ReadConn()
    client = client_with_conn(conn)
    response = client.get("/workflows?status=finished&dataset=orders&limit=10&offset=5")

    assert response.status_code == 200
    assert response.json() == {
        "items": [{
            "workflow_run_id": "wf-1",
            "domain": "sales",
            "run_count": 2,
            "succeeded_count": 2,
            "failed_count": 0,
            "running_count": 0,
        }],
        "limit": 10,
        "offset": 5,
    }
    sql, params = conn.executed[0]
    assert "cp.dashboard_workflows()" in sql
    assert params[2:4] == ["orders", "orders"]
    assert params[-2:] == [10, 5]


def test_workflow_detail_returns_dashboard_json():
    class ReadConn(FakeConn):
        def execute(self, sql, params=None):
            self.executed.append((sql, params))
            return FakeCursor({"workflow": {"workflow_run_id": "wf-1"}, "runs": []})

    conn = ReadConn()
    client = client_with_conn(conn)
    response = client.get("/workflows/wf-1")

    assert response.status_code == 200
    assert response.json() == {"workflow": {"workflow_run_id": "wf-1"}, "runs": []}
    assert conn.executed[0] == ("SELECT cp.dashboard_workflow_detail(%s)", ["wf-1"])


def test_trace_endpoints_return_rows_from_supported_functions():
    class ReadConn(FakeConn):
        def execute(self, sql, params=None):
            self.executed.append((sql, params))
            return FakeCursor(
                rows=[(0, "raw_to_curated", "output-1", "s3://raw/orders.json")],
                columns=["hop", "edge_type", "output_link_id", "raw_s3_path"],
            )

    conn = ReadConn()
    client = client_with_conn(conn)
    response = client.get("/outputs/output-1/trace")

    assert response.status_code == 200
    assert response.json() == [{
        "hop": 0,
        "edge_type": "raw_to_curated",
        "output_link_id": "output-1",
        "raw_s3_path": "s3://raw/orders.json",
    }]
    assert conn.executed[0] == ("SELECT * FROM cp.dashboard_output_trace(%s)", ["output-1"])


def test_workflow_packages_list_reads_package_registry():
    class ReadConn(FakeConn):
        def execute(self, sql, params=None):
            self.executed.append((sql, params))
            return FakeCursor(
                rows=[("pkg-1", "claims", "insurance", "desc", "ver-1", "v1", "active")],
                columns=[
                    "workflow_package_id",
                    "package_name",
                    "domain",
                    "description",
                    "workflow_package_version_id",
                    "version",
                    "status",
                ],
            )

    conn = ReadConn()
    client = client_with_conn(conn)
    response = client.get("/workflow-packages?domain=insurance&status=active")

    assert response.status_code == 200
    assert response.json()["items"][0]["workflow_package_version_id"] == "ver-1"
    assert "cp.workflow_package_version" in conn.executed[0][0]


def test_artifacts_endpoint_uses_dashboard_artifact_catalogue():
    class ReadConn(FakeConn):
        def execute(self, sql, params=None):
            self.executed.append((sql, params))
            return FakeCursor(
                rows=[("artifact-1", "raw_file", "s3://raw/orders.json")],
                columns=["artifact_id", "artifact_type", "uri"],
            )

    conn = ReadConn()
    client = client_with_conn(conn)
    response = client.get("/artifacts?workflow_run_id=wf-1")

    assert response.status_code == 200
    assert response.json() == {
        "items": [{"artifact_id": "artifact-1", "artifact_type": "raw_file", "uri": "s3://raw/orders.json"}],
        "limit": 100,
        "offset": 0,
    }
    assert conn.executed[0] == ("SELECT * FROM cp.dashboard_artifact_catalogue(%s,%s,%s,%s,%s)", [["wf-1"], None, None, None, None])


def test_idempotency_key_returns_cached_response(monkeypatch):
    request = {
        "s3_raw_path": "s3://raw/sales/orders/2026-06-05.json",
        "file_md5": "abc123",
        "business_date": "2026-06-05",
        "domain": "sales",
        "dataset": "orders",
        "idempotency_key": "register-file-1",
    }
    canonical_request = {**request, "additional_info": {}}
    request_hash = main.canonical_hash({"operation": "files.register", "body": canonical_request})
    conn = IdempotentConn(cached={
        "request_hash": request_hash,
        "response_body": {"id": "file-cached"},
    })
    monkeypatch.setattr(main.runs, "register_file", lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("should not write")))

    response = client_with_conn(conn).post("/files/register", json=request)

    assert response.status_code == 200
    assert response.json() == {"id": "file-cached"}


def test_openlineage_event_maps_to_run_lifecycle(monkeypatch):
    conn = FakeConn()
    calls = {}

    def fake_start(conn_arg, **kwargs):
        calls["start"] = kwargs
        return "run-openlineage"

    def fake_finalise(conn_arg, run_id, **kwargs):
        calls["finalise"] = {"run_id": run_id, **kwargs}

    monkeypatch.setattr(main.runs, "start", fake_start)
    monkeypatch.setattr(main.runs, "finalise", fake_finalise)
    response = client_with_conn(conn).post("/events/openlineage", json={
        "eventType": "COMPLETE",
        "run": {
            "runId": "ol-run-1",
            "facets": {
                "ods_run": {
                    "workflow_run_id": "wf-ol-1",
                    "domain": "insurance",
                    "dataset": "claim",
                    "pipeline_type": "canonicalization",
                    "business_date": "2026-06-05",
                }
            },
        },
        "job": {"namespace": "airflow", "name": "insurance.claim.canonicalization"},
        "producer": "pytest",
    })

    assert response.status_code == 200
    assert response.json()["status"] == "accepted"
    assert calls["start"]["workflow_run_id"] == "wf-ol-1"
    assert calls["start"]["trigger_type"] == "openlineage"
    assert calls["finalise"] == {
        "run_id": "run-openlineage",
        "status": "succeeded",
        "commit": False,
    }


def test_evidence_bundle_export_returns_zip(monkeypatch):
    conn = FakeConn()

    monkeypatch.setattr(main, "build_evidence_pack", lambda *args, **kwargs: {
        "target": {"schema": "ods", "table": "orders", "row_id": 7},
        "output_link": {},
        "workflow_package": {},
    })
    monkeypatch.setattr(main, "build_evidence_export_bundle", lambda evidence: (b"zip-bytes", "evidence.zip"))
    monkeypatch.setattr(main, "register_evidence_export_artifact", lambda *args, **kwargs: "artifact-1")

    response = client_with_conn(conn).get(
        "/evidence-bundles/export?target_schema=ods&target_table=orders&row_id=7"
    )

    assert response.status_code == 200
    assert response.content == b"zip-bytes"
    assert response.headers["content-type"] == "application/zip"
