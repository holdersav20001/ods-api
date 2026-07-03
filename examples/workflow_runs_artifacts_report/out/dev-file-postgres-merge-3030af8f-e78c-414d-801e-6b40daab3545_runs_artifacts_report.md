# ODS Workflow Report

- workflow_run_id: `dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545`
- domain: `developer_example`
- business_date: `2026-05-29`
- runs: `6`
- output_links: `6`
- artifacts: `8`

## Runs

| run_id | pipeline_type | dataset | status | in | out | stages |
| --- | --- | --- | --- | --- | --- | --- |
| 1e2a78b8-1bad-49a6-9ab5-158c4d0f1062 | canonicalize | customer | succeeded |  | 3 | 1 |
| 622c8463-9403-4d0e-9147-f96ebb9ae3ca | canonicalize | transaction | succeeded |  | 4 | 1 |
| e8cd0648-a8ad-4041-9061-ed4a85bbd523 | ingest | customer | succeeded |  | 3 | 1 |
| c9880bd4-31f3-410b-bb9f-dfd73c605a41 | ingest | transaction | succeeded |  | 4 | 1 |
| 1ff8d93d-dc46-479e-afb3-0f203825cf65 | merge | dev_customer_transaction_merge | succeeded |  | 4 | 1 |
| 8aba0c49-2e9a-4b7a-8c13-ac641b75f71d | sink | dev_customer_transaction_merge | succeeded |  | 4 | 1 |

## Stages

| run_id | run_type | stage | status | in | out |
| --- | --- | --- | --- | --- | --- |
| 1e2a78b8-1bad-49a6-9ab5-158c4d0f1062 | canonicalize | apply_canonical_contract | succeeded | 3 | 3 |
| 622c8463-9403-4d0e-9147-f96ebb9ae3ca | canonicalize | apply_canonical_contract | succeeded | 4 | 4 |
| e8cd0648-a8ad-4041-9061-ed4a85bbd523 | ingest | read_raw_file | succeeded | 3 | 3 |
| c9880bd4-31f3-410b-bb9f-dfd73c605a41 | ingest | read_raw_file | succeeded | 4 | 4 |
| 1ff8d93d-dc46-479e-afb3-0f203825cf65 | merge | merge_customer_transaction | succeeded | 7 | 4 |
| 8aba0c49-2e9a-4b7a-8c13-ac641b75f71d | sink | write_postgres_sink | succeeded | 4 | 4 |

## Output Links

| output_link_id | run_id | edge_type | sink | rows | target |
| --- | --- | --- | --- | --- | --- |
| 0cab6806-8b16-4852-bfe4-1bf0e9a71cad | c9880bd4-31f3-410b-bb9f-dfd73c605a41 | raw_to_curated |  | 4 | s3://developer-example/curated/transaction/2026-05-29.json |
| 1a43d90c-6090-47fa-939a-1c52aa40f512 | 1ff8d93d-dc46-479e-afb3-0f203825cf65 | merge_to_canonical |  | 4 | s3://developer-example/canonical/dev_customer_transaction_merge/2026-05-29.json |
| 2daef832-826b-477a-957e-bacdd896c159 | 622c8463-9403-4d0e-9147-f96ebb9ae3ca | curated_to_canonical |  | 4 | s3://developer-example/canonical/transaction/2026-05-29.json |
| 3f9e85aa-f7a0-4c07-b136-0fabe6ed8a46 | e8cd0648-a8ad-4041-9061-ed4a85bbd523 | raw_to_curated |  | 3 | s3://developer-example/curated/customer/2026-05-29.json |
| 7e766613-5add-4f78-bda1-5be5ea065d9d | 8aba0c49-2e9a-4b7a-8c13-ac641b75f71d | canonical_to_sink | postgres | 4 | postgres://ods/dev_customer_transaction_merge |
| cbdca4d5-f1f8-44fc-b3e2-9e956af7fc5d | 1e2a78b8-1bad-49a6-9ab5-158c4d0f1062 | curated_to_canonical |  | 3 | s3://developer-example/canonical/customer/2026-05-29.json |

## Input Edges

| input_edge_id | output_link_id | upstream_output | source_file | edge_type | rows |
| --- | --- | --- | --- | --- | --- |
| 722b3711-6118-4a1b-b2f5-ad29d6b9978c | 0cab6806-8b16-4852-bfe4-1bf0e9a71cad |  | b68795af-a180-4980-a829-fbefbbd9c5d4 | raw_to_curated | 4 |
| 96b74b09-73cb-48ea-a448-ea769263de60 | 1a43d90c-6090-47fa-939a-1c52aa40f512 | cbdca4d5-f1f8-44fc-b3e2-9e956af7fc5d |  | merge_to_canonical | 3 |
| b7492fae-6e5b-4cc0-8422-e4d68384ee19 | 1a43d90c-6090-47fa-939a-1c52aa40f512 | 2daef832-826b-477a-957e-bacdd896c159 |  | merge_to_canonical | 4 |
| ffdc0197-7c60-4737-8cf5-21cd86be969d | 2daef832-826b-477a-957e-bacdd896c159 | 0cab6806-8b16-4852-bfe4-1bf0e9a71cad |  | curated_to_canonical | 4 |
| 2b02ba97-db67-4f9a-b067-27918de8b15f | 3f9e85aa-f7a0-4c07-b136-0fabe6ed8a46 |  | 9ef54ff4-78a4-4152-a950-b9f8190d239a | raw_to_curated | 3 |
| 93d6ea09-b5ea-4511-a713-5bb2711239df | 7e766613-5add-4f78-bda1-5be5ea065d9d | 1a43d90c-6090-47fa-939a-1c52aa40f512 |  | canonical_to_sink | 4 |
| 1cd6a111-d9e5-4902-b2f9-90a5ed06fe44 | cbdca4d5-f1f8-44fc-b3e2-9e956af7fc5d | 3f9e85aa-f7a0-4c07-b136-0fabe6ed8a46 |  | curated_to_canonical | 3 |

## Target Visibility

| visibility_id | dataset | target | status | replacement_key | output_link_id |
| --- | --- | --- | --- | --- | --- |
| 361cdd6e-657f-4fb4-8a7e-83116e9651df | dev_customer_transaction_merge | ods.dev_customer_transaction_merge | Y | T100 | 7e766613-5add-4f78-bda1-5be5ea065d9d |
| fcb94668-35dc-4c36-8a96-af92c2e547b8 | dev_customer_transaction_merge | ods.dev_customer_transaction_merge | Y | T101 | 7e766613-5add-4f78-bda1-5be5ea065d9d |
| fb15c030-9f22-4fc6-8bb9-74c2132166db | dev_customer_transaction_merge | ods.dev_customer_transaction_merge | Y | T102 | 7e766613-5add-4f78-bda1-5be5ea065d9d |
| d7d6b8fd-b039-4dd6-94a7-7f89c970075c | dev_customer_transaction_merge | ods.dev_customer_transaction_merge | Y | T103 | 7e766613-5add-4f78-bda1-5be5ea065d9d |

## Artifacts

| artifact_id | type | role | dataset | state | uri | output_link_id |
| --- | --- | --- | --- | --- | --- | --- |
| 9d9a7a37-e03a-4368-a871-88521324b00f | other | lineage_output | customer | active | s3://developer-example/canonical/customer/2026-05-29.json | cbdca4d5-f1f8-44fc-b3e2-9e956af7fc5d |
| 18e764d1-f998-4c9d-984b-f3d68665ac66 | other | lineage_output | dev_customer_transaction_merge | active | s3://developer-example/canonical/dev_customer_transaction_merge/2026-05-29.json | 1a43d90c-6090-47fa-939a-1c52aa40f512 |
| 6ca7bd17-b239-4c8b-be1d-689b82d68b1c | other | lineage_output | transaction | active | s3://developer-example/canonical/transaction/2026-05-29.json | 2daef832-826b-477a-957e-bacdd896c159 |
| 18c7613d-8f8d-4586-b25c-6cdf7c1c5c67 | other | lineage_output | customer | active | s3://developer-example/curated/customer/2026-05-29.json | 3f9e85aa-f7a0-4c07-b136-0fabe6ed8a46 |
| 038bebbf-797e-46c3-ba61-270ff888e613 | other | lineage_output | transaction | active | s3://developer-example/curated/transaction/2026-05-29.json | 0cab6806-8b16-4852-bfe4-1bf0e9a71cad |
| 466374f8-b1ec-441f-9868-6b5e06d7661c | postgres_table | lineage_output | dev_customer_transaction_merge | active | postgres://ods/dev_customer_transaction_merge | 7e766613-5add-4f78-bda1-5be5ea065d9d |
| e97d9045-c53c-45fa-abd1-84bd2140e600 | raw_file | source_file | customer | registered | s3://developer-example/raw/customer/2026-05-29.json |  |
| 4eaa7218-8802-4d44-8e4d-c94fd7564454 | raw_file | source_file | transaction | registered | s3://developer-example/raw/transaction/2026-05-29.json |  |

## Raw JSON

<details><summary>workflow detail</summary>

```json
{
  "output_links": [
    {
      "consumer_run_id": "c9880bd4-31f3-410b-bb9f-dfd73c605a41",
      "created_at": "2026-06-08T09:42:44.867364+00:00",
      "edge_type": "raw_to_curated",
      "input_edges": [
        {
          "edge_type": "raw_to_curated",
          "input_edge_id": "722b3711-6118-4a1b-b2f5-ad29d6b9978c",
          "input_slot": 0,
          "output_link_id": "0cab6806-8b16-4852-bfe4-1bf0e9a71cad",
          "record_count": 4,
          "source_file_id": "b68795af-a180-4980-a829-fbefbbd9c5d4",
          "source_ref": {
            "format": "json",
            "path": "s3://developer-example/raw/transaction/2026-05-29.json",
            "slot_name": "raw"
          },
          "upstream_output_link_id": null,
          "upstream_run_id": null
        }
      ],
      "output_link_id": "0cab6806-8b16-4852-bfe4-1bf0e9a71cad",
      "record_count": 4,
      "sink_type": null,
      "target_ref": {
        "content_hash": "c351b4435b3d27d78acb2f598039703a",
        "path": "s3://developer-example/curated/transaction/2026-05-29.json",
        "version": 1
      },
      "transform_version": "raw-json-ingest-v1",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "consumer_run_id": "1ff8d93d-dc46-479e-afb3-0f203825cf65",
      "created_at": "2026-06-08T09:42:44.867364+00:00",
      "edge_type": "merge_to_canonical",
      "input_edges": [
        {
          "edge_type": "merge_to_canonical",
          "input_edge_id": "96b74b09-73cb-48ea-a448-ea769263de60",
          "input_slot": 0,
          "output_link_id": "1a43d90c-6090-47fa-939a-1c52aa40f512",
          "record_count": 3,
          "source_file_id": null,
          "source_ref": {
            "join_key": "customer_id",
            "slot_name": "customer"
          },
          "upstream_output_link_id": "cbdca4d5-f1f8-44fc-b3e2-9e956af7fc5d",
          "upstream_run_id": "1e2a78b8-1bad-49a6-9ab5-158c4d0f1062"
        },
        {
          "edge_type": "merge_to_canonical",
          "input_edge_id": "b7492fae-6e5b-4cc0-8422-e4d68384ee19",
          "input_slot": 1,
          "output_link_id": "1a43d90c-6090-47fa-939a-1c52aa40f512",
          "record_count": 4,
          "source_file_id": null,
          "source_ref": {
            "join_key": "customer_id",
            "slot_name": "transaction"
          },
          "upstream_output_link_id": "2daef832-826b-477a-957e-bacdd896c159",
          "upstream_run_id": "622c8463-9403-4d0e-9147-f96ebb9ae3ca"
        }
      ],
      "output_link_id": "1a43d90c-6090-47fa-939a-1c52aa40f512",
      "record_count": 4,
      "sink_type": null,
      "target_ref": {
        "content_hash": "ebc264cd4bd748b5e02cc64c9eab1c3c2bfd8caccdadf4eb992d336775df5a1d",
        "path": "s3://developer-example/canonical/dev_customer_transaction_merge/2026-05-29.json",
        "version": 1
      },
      "transform_version": "customer_transaction_merge-v1",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "consumer_run_id": "622c8463-9403-4d0e-9147-f96ebb9ae3ca",
      "created_at": "2026-06-08T09:42:44.867364+00:00",
      "edge_type": "curated_to_canonical",
      "input_edges": [
        {
          "edge_type": "curated_to_canonical",
          "input_edge_id": "ffdc0197-7c60-4737-8cf5-21cd86be969d",
          "input_slot": 0,
          "output_link_id": "2daef832-826b-477a-957e-bacdd896c159",
          "record_count": 4,
          "source_file_id": null,
          "source_ref": {
            "contract": "transaction_canonical",
            "slot_name": "transaction"
          },
          "upstream_output_link_id": "0cab6806-8b16-4852-bfe4-1bf0e9a71cad",
          "upstream_run_id": "c9880bd4-31f3-410b-bb9f-dfd73c605a41"
        }
      ],
      "output_link_id": "2daef832-826b-477a-957e-bacdd896c159",
      "record_count": 4,
      "sink_type": null,
      "target_ref": {
        "content_hash": "f46a619465d2b69694557909477b6f97f4b2c299e4846d7c3dff9d075db3580c",
        "path": "s3://developer-example/canonical/transaction/2026-05-29.json",
        "version": 1
      },
      "transform_version": "transaction_canonical-v1",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "consumer_run_id": "e8cd0648-a8ad-4041-9061-ed4a85bbd523",
      "created_at": "2026-06-08T09:42:44.867364+00:00",
      "edge_type": "raw_to_curated",
      "input_edges": [
        {
          "edge_type": "raw_to_curated",
          "input_edge_id": "2b02ba97-db67-4f9a-b067-27918de8b15f",
          "input_slot": 0,
          "output_link_id": "3f9e85aa-f7a0-4c07-b136-0fabe6ed8a46",
          "record_count": 3,
          "source_file_id": "9ef54ff4-78a4-4152-a950-b9f8190d239a",
          "source_ref": {
            "format": "json",
            "path": "s3://developer-example/raw/customer/2026-05-29.json",
            "slot_name": "raw"
          },
          "upstream_output_link_id": null,
          "upstream_run_id": null
        }
      ],
      "output_link_id": "3f9e85aa-f7a0-4c07-b136-0fabe6ed8a46",
      "record_count": 3,
      "sink_type": null,
      "target_ref": {
        "content_hash": "7e0a205b7eebdae4732bfef70aaf966c",
        "path": "s3://developer-example/curated/customer/2026-05-29.json",
        "version": 1
      },
      "transform_version": "raw-json-ingest-v1",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "consumer_run_id": "8aba0c49-2e9a-4b7a-8c13-ac641b75f71d",
      "created_at": "2026-06-08T09:42:44.867364+00:00",
      "edge_type": "canonical_to_sink",
      "input_edges": [
        {
          "edge_type": "canonical_to_sink",
          "input_edge_id": "93d6ea09-b5ea-4511-a713-5bb2711239df",
          "input_slot": 0,
          "output_link_id": "7e766613-5add-4f78-bda1-5be5ea065d9d",
          "record_count": 4,
          "source_file_id": null,
          "source_ref": {
            "slot_name": "merged_customer_transaction",
            "target_table": "ods.dev_customer_transaction_merge"
          },
          "upstream_output_link_id": "1a43d90c-6090-47fa-939a-1c52aa40f512",
          "upstream_run_id": "1ff8d93d-dc46-479e-afb3-0f203825cf65"
        }
      ],
      "output_link_id": "7e766613-5add-4f78-bda1-5be5ea065d9d",
      "record_count": 4,
      "sink_type": "postgres",
      "target_ref": {
        "content_hash": "97e85d0f12b8b379475c939b9a18ee22e5fb2e8f56c6df3c7466f65850c7c7f3",
        "path": "postgres://ods/dev_customer_transaction_merge",
        "version": 1
      },
      "transform_version": "postgres_sink-v1",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "consumer_run_id": "1e2a78b8-1bad-49a6-9ab5-158c4d0f1062",
      "created_at": "2026-06-08T09:42:44.867364+00:00",
      "edge_type": "curated_to_canonical",
      "input_edges": [
        {
          "edge_type": "curated_to_canonical",
          "input_edge_id": "1cd6a111-d9e5-4902-b2f9-90a5ed06fe44",
          "input_slot": 0,
          "output_link_id": "cbdca4d5-f1f8-44fc-b3e2-9e956af7fc5d",
          "record_count": 3,
          "source_file_id": null,
          "source_ref": {
            "contract": "customer_canonical",
            "slot_name": "customer"
          },
          "upstream_output_link_id": "3f9e85aa-f7a0-4c07-b136-0fabe6ed8a46",
          "upstream_run_id": "e8cd0648-a8ad-4041-9061-ed4a85bbd523"
        }
      ],
      "output_link_id": "cbdca4d5-f1f8-44fc-b3e2-9e956af7fc5d",
      "record_count": 3,
      "sink_type": null,
      "target_ref": {
        "content_hash": "1ad6343b872f2c3ac48093d0465be8f87ace0b4623c19d2064898b9872667102",
        "path": "s3://developer-example/canonical/customer/2026-05-29.json",
        "version": 1
      },
      "transform_version": "customer_canonical-v1",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    }
  ],
  "runs": [
    {
      "business_date": "2026-05-29",
      "dataset": "customer",
      "domain": "developer_example",
      "error": null,
      "file_id": null,
      "finished_at": "2026-06-08T09:42:44.976372+00:00",
      "orchestrator_dag_id": null,
      "orchestrator_map_index": null,
      "orchestrator_payload": {},
      "orchestrator_run_id": null,
      "orchestrator_task_id": null,
      "orchestrator_try_number": null,
      "orchestrator_type": null,
      "orchestrator_url": null,
      "pipeline_type": "canonicalize",
      "record_count_in": null,
      "record_count_out": 3,
      "replay_of_run_id": null,
      "run_id": "1e2a78b8-1bad-49a6-9ab5-158c4d0f1062",
      "stages": [
        {
          "additional_info": {},
          "attempt": 1,
          "finished_at": "2026-06-08T09:42:44.970472+00:00",
          "metrics": {
            "contract": "C:\\Users\\Holde\\development\\ods-api\\examples\\file_to_postgres_merge\\config\\customer_canonical.yml",
            "contract_hash": "6a39cd02031c7d7bb62f1ba89da5393c8b3dea48fbef95307e0e0e7d856bba54"
          },
          "record_count_in": 3,
          "record_count_out": 3,
          "run_id": "1e2a78b8-1bad-49a6-9ab5-158c4d0f1062",
          "stage": "apply_canonical_contract",
          "stage_log_id": 4753,
          "started_at": "2026-06-08T09:42:44.867364+00:00",
          "status": "succeeded"
        }
      ],
      "started_at": "2026-06-08T09:42:44.867364+00:00",
      "status": "succeeded",
      "trigger_type": "manual",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "business_date": "2026-05-29",
      "dataset": "transaction",
      "domain": "developer_example",
      "error": null,
      "file_id": null,
      "finished_at": "2026-06-08T09:42:44.984112+00:00",
      "orchestrator_dag_id": null,
      "orchestrator_map_index": null,
      "orchestrator_payload": {},
      "orchestrator_run_id": null,
      "orchestrator_task_id": null,
      "orchestrator_try_number": null,
      "orchestrator_type": null,
      "orchestrator_url": null,
      "pipeline_type": "canonicalize",
      "record_count_in": null,
      "record_count_out": 4,
      "replay_of_run_id": null,
      "run_id": "622c8463-9403-4d0e-9147-f96ebb9ae3ca",
      "stages": [
        {
          "additional_info": {},
          "attempt": 1,
          "finished_at": "2026-06-08T09:42:44.97939+00:00",
          "metrics": {
            "contract": "C:\\Users\\Holde\\development\\ods-api\\examples\\file_to_postgres_merge\\config\\transaction_canonical.yml",
            "contract_hash": "2b27499e3dd53680854749fa18fa6d7da20c29210d99082027cc6f707ec85f8e"
          },
          "record_count_in": 4,
          "record_count_out": 4,
          "run_id": "622c8463-9403-4d0e-9147-f96ebb9ae3ca",
          "stage": "apply_canonical_contract",
          "stage_log_id": 4754,
          "started_at": "2026-06-08T09:42:44.867364+00:00",
          "status": "succeeded"
        }
      ],
      "started_at": "2026-06-08T09:42:44.867364+00:00",
      "status": "succeeded",
      "trigger_type": "manual",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "business_date": "2026-05-29",
      "dataset": "customer",
      "domain": "developer_example",
      "error": null,
      "file_id": "9ef54ff4-78a4-4152-a950-b9f8190d239a",
      "finished_at": "2026-06-08T09:42:44.952768+00:00",
      "orchestrator_dag_id": null,
      "orchestrator_map_index": null,
      "orchestrator_payload": {},
      "orchestrator_run_id": null,
      "orchestrator_task_id": null,
      "orchestrator_try_number": null,
      "orchestrator_type": null,
      "orchestrator_url": null,
      "pipeline_type": "ingest",
      "record_count_in": null,
      "record_count_out": 3,
      "replay_of_run_id": null,
      "run_id": "e8cd0648-a8ad-4041-9061-ed4a85bbd523",
      "stages": [
        {
          "additional_info": {},
          "attempt": 1,
          "finished_at": "2026-06-08T09:42:44.935053+00:00",
          "metrics": {
            "example": true,
            "raw_path": "s3://developer-example/raw/customer/2026-05-29.json"
          },
          "record_count_in": 3,
          "record_count_out": 3,
          "run_id": "e8cd0648-a8ad-4041-9061-ed4a85bbd523",
          "stage": "read_raw_file",
          "stage_log_id": 4751,
          "started_at": "2026-06-08T09:42:44.867364+00:00",
          "status": "succeeded"
        }
      ],
      "started_at": "2026-06-08T09:42:44.867364+00:00",
      "status": "succeeded",
      "trigger_type": "manual",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "business_date": "2026-05-29",
      "dataset": "transaction",
      "domain": "developer_example",
      "error": null,
      "file_id": "b68795af-a180-4980-a829-fbefbbd9c5d4",
      "finished_at": "2026-06-08T09:42:44.966445+00:00",
      "orchestrator_dag_id": null,
      "orchestrator_map_index": null,
      "orchestrator_payload": {},
      "orchestrator_run_id": null,
      "orchestrator_task_id": null,
      "orchestrator_try_number": null,
      "orchestrator_type": null,
      "orchestrator_url": null,
      "pipeline_type": "ingest",
      "record_count_in": null,
      "record_count_out": 4,
      "replay_of_run_id": null,
      "run_id": "c9880bd4-31f3-410b-bb9f-dfd73c605a41",
      "stages": [
        {
          "additional_info": {},
          "attempt": 1,
          "finished_at": "2026-06-08T09:42:44.960159+00:00",
          "metrics": {
            "example": true,
            "raw_path": "s3://developer-example/raw/transaction/2026-05-29.json"
          },
          "record_count_in": 4,
          "record_count_out": 4,
          "run_id": "c9880bd4-31f3-410b-bb9f-dfd73c605a41",
          "stage": "read_raw_file",
          "stage_log_id": 4752,
          "started_at": "2026-06-08T09:42:44.867364+00:00",
          "status": "succeeded"
        }
      ],
      "started_at": "2026-06-08T09:42:44.867364+00:00",
      "status": "succeeded",
      "trigger_type": "manual",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "business_date": "2026-05-29",
      "dataset": "dev_customer_transaction_merge",
      "domain": "developer_example",
      "error": null,
      "file_id": null,
      "finished_at": "2026-06-08T09:42:44.992006+00:00",
      "orchestrator_dag_id": null,
      "orchestrator_map_index": null,
      "orchestrator_payload": {},
      "orchestrator_run_id": null,
      "orchestrator_task_id": null,
      "orchestrator_try_number": null,
      "orchestrator_type": null,
      "orchestrator_url": null,
      "pipeline_type": "merge",
      "record_count_in": null,
      "record_count_out": 4,
      "replay_of_run_id": null,
      "run_id": "1ff8d93d-dc46-479e-afb3-0f203825cf65",
      "stages": [
        {
          "additional_info": {},
          "attempt": 1,
          "finished_at": "2026-06-08T09:42:44.986536+00:00",
          "metrics": {
            "contract": "C:\\Users\\Holde\\development\\ods-api\\examples\\file_to_postgres_merge\\config\\customer_transaction_merge.yml",
            "join_key": "customer_id"
          },
          "record_count_in": 7,
          "record_count_out": 4,
          "run_id": "1ff8d93d-dc46-479e-afb3-0f203825cf65",
          "stage": "merge_customer_transaction",
          "stage_log_id": 4755,
          "started_at": "2026-06-08T09:42:44.867364+00:00",
          "status": "succeeded"
        }
      ],
      "started_at": "2026-06-08T09:42:44.867364+00:00",
      "status": "succeeded",
      "trigger_type": "manual",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "business_date": "2026-05-29",
      "dataset": "dev_customer_transaction_merge",
      "domain": "developer_example",
      "error": null,
      "file_id": null,
      "finished_at": "2026-06-08T09:42:45.032037+00:00",
      "orchestrator_dag_id": null,
      "orchestrator_map_index": null,
      "orchestrator_payload": {},
      "orchestrator_run_id": null,
      "orchestrator_task_id": null,
      "orchestrator_try_number": null,
      "orchestrator_type": null,
      "orchestrator_url": null,
      "pipeline_type": "sink",
      "record_count_in": null,
      "record_count_out": 4,
      "replay_of_run_id": null,
      "run_id": "8aba0c49-2e9a-4b7a-8c13-ac641b75f71d",
      "stages": [
        {
          "additional_info": {},
          "attempt": 1,
          "finished_at": "2026-06-08T09:42:44.998208+00:00",
          "metrics": {
            "contract": "C:\\Users\\Holde\\development\\ods-api\\examples\\file_to_postgres_merge\\config\\postgres_sink.yml",
            "target_table": "ods.dev_customer_transaction_merge"
          },
          "record_count_in": 4,
          "record_count_out": 4,
          "run_id": "8aba0c49-2e9a-4b7a-8c13-ac641b75f71d",
          "stage": "write_postgres_sink",
          "stage_log_id": 4756,
          "started_at": "2026-06-08T09:42:44.867364+00:00",
          "status": "succeeded"
        }
      ],
      "started_at": "2026-06-08T09:42:44.867364+00:00",
      "status": "succeeded",
      "trigger_type": "manual",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    }
  ],
  "target_visibility": [
    {
      "activated_at": "2026-06-08T09:42:45.037056+00:00",
      "business_date": "2026-05-29",
      "created_at": "2026-06-08T09:42:45.037056+00:00",
      "dataset": "dev_customer_transaction_merge",
      "deactivated_at": null,
      "domain": "developer_example",
      "file_id": null,
      "output_link_id": "7e766613-5add-4f78-bda1-5be5ea065d9d",
      "producer_run_id": "8aba0c49-2e9a-4b7a-8c13-ac641b75f71d",
      "reason": "developer skeleton example",
      "replacement_key": "T100",
      "replacement_scope": "business_key",
      "sink_type": "postgres",
      "status": "Y",
      "superseded_by": null,
      "target_name": "ods.dev_customer_transaction_merge",
      "visibility_id": "361cdd6e-657f-4fb4-8a7e-83116e9651df",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "activated_at": "2026-06-08T09:42:45.041716+00:00",
      "business_date": "2026-05-29",
      "created_at": "2026-06-08T09:42:45.041716+00:00",
      "dataset": "dev_customer_transaction_merge",
      "deactivated_at": null,
      "domain": "developer_example",
      "file_id": null,
      "output_link_id": "7e766613-5add-4f78-bda1-5be5ea065d9d",
      "producer_run_id": "8aba0c49-2e9a-4b7a-8c13-ac641b75f71d",
      "reason": "developer skeleton example",
      "replacement_key": "T101",
      "replacement_scope": "business_key",
      "sink_type": "postgres",
      "status": "Y",
      "superseded_by": null,
      "target_name": "ods.dev_customer_transaction_merge",
      "visibility_id": "fcb94668-35dc-4c36-8a96-af92c2e547b8",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "activated_at": "2026-06-08T09:42:45.043074+00:00",
      "business_date": "2026-05-29",
      "created_at": "2026-06-08T09:42:45.043074+00:00",
      "dataset": "dev_customer_transaction_merge",
      "deactivated_at": null,
      "domain": "developer_example",
      "file_id": null,
      "output_link_id": "7e766613-5add-4f78-bda1-5be5ea065d9d",
      "producer_run_id": "8aba0c49-2e9a-4b7a-8c13-ac641b75f71d",
      "reason": "developer skeleton example",
      "replacement_key": "T102",
      "replacement_scope": "business_key",
      "sink_type": "postgres",
      "status": "Y",
      "superseded_by": null,
      "target_name": "ods.dev_customer_transaction_merge",
      "visibility_id": "fb15c030-9f22-4fc6-8bb9-74c2132166db",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    },
    {
      "activated_at": "2026-06-08T09:42:45.044414+00:00",
      "business_date": "2026-05-29",
      "created_at": "2026-06-08T09:42:45.044414+00:00",
      "dataset": "dev_customer_transaction_merge",
      "deactivated_at": null,
      "domain": "developer_example",
      "file_id": null,
      "output_link_id": "7e766613-5add-4f78-bda1-5be5ea065d9d",
      "producer_run_id": "8aba0c49-2e9a-4b7a-8c13-ac641b75f71d",
      "reason": "developer skeleton example",
      "replacement_key": "T103",
      "replacement_scope": "business_key",
      "sink_type": "postgres",
      "status": "Y",
      "superseded_by": null,
      "target_name": "ods.dev_customer_transaction_merge",
      "visibility_id": "d7d6b8fd-b039-4dd6-94a7-7f89c970075c",
      "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
    }
  ],
  "workflow": {
    "business_date": "2026-05-29",
    "datasets": [
      "customer",
      "dev_customer_transaction_merge",
      "transaction"
    ],
    "domain": "developer_example",
    "failed_count": 0,
    "first_started_at": "2026-06-08T09:42:44.867364+00:00",
    "has_replay": false,
    "input_count": 7,
    "last_finished_at": "2026-06-08T09:42:45.032037+00:00",
    "orchestrator_dag_id": null,
    "orchestrator_run_id": null,
    "orchestrator_type": null,
    "output_count": 6,
    "pipeline_types": [
      "canonicalize",
      "ingest",
      "merge",
      "sink"
    ],
    "run_count": 6,
    "running_count": 0,
    "stage_count": 6,
    "succeeded_count": 6,
    "target_visibility_count": 4,
    "trigger_type": "manual",
    "workflow_run_id": "dev-file-postgres-merge-3030af8f-e78c-414d-801e-6b40daab3545"
  }
}
```

</details>
