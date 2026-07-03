-- ODS control-plane current-state schema
-- Generated from live Postgres metadata; this is not a migration script.
-- Contains schemas, types, sequences, tables, constraints, views, functions, triggers, and indexes.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE SCHEMA IF NOT EXISTS "cp";
CREATE SCHEMA IF NOT EXISTS "ods";

CREATE SEQUENCE IF NOT EXISTS "cp"."reconciliation_log_recon_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "cp"."run_log_seq_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "cp"."run_stage_log_stage_log_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "cp"."target_compaction_audit_compaction_audit_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."business_date_order_merge_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."business_date_order_summary_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."customer_reference_silver_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."customer_transaction_daily_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."customer_transaction_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."enriched_order_merge_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."incremental_order_merge_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."orders_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."policy_claim_daily_dlq_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."policy_claim_daily_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."policy_claim_dlq_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."policy_claim_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;
CREATE SEQUENCE IF NOT EXISTS "ods"."silver_incremental_order_merge_row_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 NO CYCLE;

CREATE TABLE IF NOT EXISTS "cp"."api_idempotency_log" (
  "idempotency_key" text NOT NULL,
  "operation" text NOT NULL,
  "request_hash" text NOT NULL,
  "request_body" jsonb NOT NULL,
  "response_body" jsonb,
  "status" text DEFAULT 'processing'::text NOT NULL,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "completed_at" timestamp with time zone
);

CREATE TABLE IF NOT EXISTS "cp"."artifact_catalogue" (
  "artifact_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "artifact_type" text NOT NULL,
  "artifact_role" text,
  "domain" text,
  "dataset" text,
  "business_date" date,
  "uri" text NOT NULL,
  "content_hash" text NOT NULL,
  "format" text,
  "storage_state" text DEFAULT 'active'::text NOT NULL,
  "workflow_run_id" text,
  "producer_run_id" uuid,
  "output_link_id" uuid,
  "source_file_id" uuid,
  "workflow_package_version_id" uuid,
  "metadata" jsonb DEFAULT '{}'::jsonb NOT NULL,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "updated_at" timestamp with time zone DEFAULT now() NOT NULL,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."dataset_config" (
  "domain" text NOT NULL,
  "dataset" text NOT NULL,
  "key_fields" jsonb NOT NULL,
  "write_mode" text NOT NULL,
  "sink_type" text,
  "sink_config" jsonb,
  "dq_rules" jsonb,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."dlq" (
  "dlq_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "run_id" uuid NOT NULL,
  "stage" text NOT NULL,
  "reason" text NOT NULL,
  "source_ref" jsonb,
  "payload_ref" text,
  "record_count" bigint NOT NULL,
  "replayed_at" timestamp with time zone,
  "replay_run_id" uuid,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "status" text DEFAULT 'open'::text NOT NULL,
  "failed_payload" jsonb,
  "quarantine_output_link_id" uuid,
  "resolved_by_run_id" uuid,
  "resolved_by_output_link_id" uuid,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."edge_type" (
  "edge_type" text NOT NULL,
  "is_provenance" boolean NOT NULL,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."file_catalogue" (
  "file_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "s3_raw_path" text NOT NULL,
  "file_md5" text NOT NULL,
  "business_date" date NOT NULL,
  "state" text DEFAULT 'registered'::text NOT NULL,
  "domain" text,
  "dataset" text,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."lineage_edge" (
  "lineage_edge_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "lineage_link_id" uuid NOT NULL,
  "upstream_run_id" uuid,
  "source_file_id" uuid,
  "input_slot" integer DEFAULT 0 NOT NULL,
  "edge_type" text NOT NULL,
  "source_ref" jsonb,
  "record_count" bigint NOT NULL,
  "upstream_lineage_link_id" uuid,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."lineage_link" (
  "lineage_link_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "consumer_run_id" uuid NOT NULL,
  "edge_type" text NOT NULL,
  "sink_type" text,
  "target_ref" jsonb NOT NULL,
  "transform_version" text,
  "record_count" bigint NOT NULL,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."reconciliation_log" (
  "recon_id" bigint DEFAULT nextval('cp.reconciliation_log_recon_id_seq'::regclass) NOT NULL,
  "run_id" uuid NOT NULL,
  "check_type" text NOT NULL,
  "source_count" bigint NOT NULL,
  "accounted_count" bigint NOT NULL,
  "discrepancy" bigint NOT NULL,
  "status" text NOT NULL,
  "metrics" jsonb,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."run_log" (
  "run_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "workflow_run_id" text NOT NULL,
  "trigger_type" text NOT NULL,
  "replay_of_run_id" uuid,
  "pipeline_type" text NOT NULL,
  "domain" text NOT NULL,
  "dataset" text NOT NULL,
  "business_date" date NOT NULL,
  "file_id" uuid,
  "status" text DEFAULT 'running'::text NOT NULL,
  "record_count_in" bigint,
  "record_count_out" bigint,
  "error" text,
  "started_at" timestamp with time zone DEFAULT now() NOT NULL,
  "finished_at" timestamp with time zone,
  "orchestrator_type" text,
  "orchestrator_dag_id" text,
  "orchestrator_run_id" text,
  "orchestrator_task_id" text,
  "orchestrator_try_number" integer,
  "orchestrator_map_index" integer,
  "orchestrator_url" text,
  "orchestrator_payload" jsonb DEFAULT '{}'::jsonb NOT NULL,
  "seq" bigint DEFAULT nextval('cp.run_log_seq_seq'::regclass) NOT NULL,
  "workflow_package_version_id" uuid,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."run_stage_log" (
  "stage_log_id" bigint DEFAULT nextval('cp.run_stage_log_stage_log_id_seq'::regclass) NOT NULL,
  "run_id" uuid NOT NULL,
  "stage" text NOT NULL,
  "attempt" integer DEFAULT 1 NOT NULL,
  "status" text NOT NULL,
  "record_count_in" bigint,
  "record_count_out" bigint,
  "metrics" jsonb,
  "started_at" timestamp with time zone DEFAULT now() NOT NULL,
  "finished_at" timestamp with time zone,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."schema_contract" (
  "schema_contract_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "domain" text NOT NULL,
  "dataset" text NOT NULL,
  "layer" text NOT NULL,
  "schema_version" text NOT NULL,
  "required_columns" jsonb DEFAULT '[]'::jsonb NOT NULL,
  "nullable_columns" jsonb DEFAULT '[]'::jsonb NOT NULL,
  "business_key" jsonb DEFAULT '[]'::jsonb NOT NULL,
  "replacement_scope" text DEFAULT 'business_key'::text NOT NULL,
  "replacement_key_template" text,
  "effective_from" date,
  "effective_to" date,
  "created_at" timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
  "validation_rules" jsonb DEFAULT '{}'::jsonb NOT NULL,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."target_compaction_audit" (
  "compaction_audit_id" bigint DEFAULT nextval('cp.target_compaction_audit_compaction_audit_id_seq'::regclass) NOT NULL,
  "compaction_run_id" uuid NOT NULL,
  "domain" text NOT NULL,
  "dataset" text NOT NULL,
  "target_name" text NOT NULL,
  "business_date" date NOT NULL,
  "inactive_output_link_id" uuid NOT NULL,
  "rows_deleted" bigint DEFAULT 0 NOT NULL,
  "retained_anchor_links" jsonb DEFAULT '[]'::jsonb NOT NULL,
  "proof" jsonb DEFAULT '{}'::jsonb NOT NULL,
  "compacted_at" timestamp with time zone DEFAULT now() NOT NULL,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."workflow_package" (
  "workflow_package_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "package_name" text NOT NULL,
  "domain" text NOT NULL,
  "description" text,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "cp"."workflow_package_version" (
  "workflow_package_version_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "workflow_package_id" uuid NOT NULL,
  "version" text NOT NULL,
  "canonical_package" jsonb NOT NULL,
  "ol_json" jsonb NOT NULL,
  "package_hash" text NOT NULL,
  "ol_hash" text NOT NULL,
  "status" text DEFAULT 'draft'::text NOT NULL,
  "approved_by" text,
  "approved_at" timestamp with time zone,
  "activated_at" timestamp with time zone,
  "retired_at" timestamp with time zone,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "additional_info" jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS "ods"."business_date_order_merge" (
  "row_id" bigint DEFAULT nextval('business_date_order_merge_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_output_link_id" uuid,
  "_ods_source_file_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."business_date_order_summary" (
  "row_id" bigint DEFAULT nextval('business_date_order_summary_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_output_link_id" uuid,
  "_ods_source_file_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."customer_reference_silver" (
  "row_id" bigint DEFAULT nextval('customer_reference_silver_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_output_link_id" uuid,
  "_ods_source_file_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."customer_transaction" (
  "row_id" bigint DEFAULT nextval('customer_transaction_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_output_link_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."customer_transaction_daily" (
  "row_id" bigint DEFAULT nextval('customer_transaction_daily_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_output_link_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."enriched_order_merge" (
  "row_id" bigint DEFAULT nextval('enriched_order_merge_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_output_link_id" uuid,
  "_ods_source_file_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."incremental_order_merge" (
  "row_id" bigint DEFAULT nextval('incremental_order_merge_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_output_link_id" uuid,
  "_ods_source_file_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."orders" (
  "row_id" bigint DEFAULT nextval('orders_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_source_file_id" uuid,
  "_ods_output_link_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."policy_claim" (
  "row_id" bigint DEFAULT nextval('policy_claim_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_source_file_id" uuid,
  "_ods_output_link_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."policy_claim_daily" (
  "row_id" bigint DEFAULT nextval('policy_claim_daily_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_source_file_id" uuid,
  "_ods_output_link_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."policy_claim_daily_dlq" (
  "row_id" bigint DEFAULT nextval('policy_claim_daily_dlq_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_source_file_id" uuid,
  "_ods_output_link_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."policy_claim_dlq" (
  "row_id" bigint DEFAULT nextval('policy_claim_dlq_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_source_file_id" uuid,
  "_ods_output_link_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."silver_incremental_order_merge" (
  "row_id" bigint DEFAULT nextval('silver_incremental_order_merge_row_id_seq'::regclass) NOT NULL,
  "payload" jsonb NOT NULL,
  "_ods_workflow_run_id" text,
  "_ods_lineage_link_id" uuid NOT NULL,
  "_ods_output_link_id" uuid,
  "_ods_source_file_id" uuid
);

CREATE TABLE IF NOT EXISTS "ods"."target_visibility" (
  "visibility_id" uuid DEFAULT gen_random_uuid() NOT NULL,
  "domain" text NOT NULL,
  "dataset" text NOT NULL,
  "business_date" date NOT NULL,
  "sink_type" text NOT NULL,
  "target_name" text NOT NULL,
  "file_id" uuid,
  "lineage_link_id" uuid NOT NULL,
  "producer_run_id" uuid NOT NULL,
  "workflow_run_id" text NOT NULL,
  "replacement_scope" text DEFAULT 'slice'::text NOT NULL,
  "replacement_key" text NOT NULL,
  "status" character(1) NOT NULL,
  "activated_at" timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
  "deactivated_at" timestamp with time zone,
  "superseded_by" uuid,
  "reason" text,
  "created_at" timestamp with time zone DEFAULT clock_timestamp() NOT NULL
);

ALTER SEQUENCE "cp"."reconciliation_log_recon_id_seq" OWNED BY "cp"."reconciliation_log"."recon_id";
ALTER SEQUENCE "cp"."run_log_seq_seq" OWNED BY "cp"."run_log"."seq";
ALTER SEQUENCE "cp"."run_stage_log_stage_log_id_seq" OWNED BY "cp"."run_stage_log"."stage_log_id";
ALTER SEQUENCE "cp"."target_compaction_audit_compaction_audit_id_seq" OWNED BY "cp"."target_compaction_audit"."compaction_audit_id";
ALTER SEQUENCE "ods"."business_date_order_merge_row_id_seq" OWNED BY "ods"."business_date_order_merge"."row_id";
ALTER SEQUENCE "ods"."business_date_order_summary_row_id_seq" OWNED BY "ods"."business_date_order_summary"."row_id";
ALTER SEQUENCE "ods"."customer_reference_silver_row_id_seq" OWNED BY "ods"."customer_reference_silver"."row_id";
ALTER SEQUENCE "ods"."customer_transaction_daily_row_id_seq" OWNED BY "ods"."customer_transaction_daily"."row_id";
ALTER SEQUENCE "ods"."customer_transaction_row_id_seq" OWNED BY "ods"."customer_transaction"."row_id";
ALTER SEQUENCE "ods"."enriched_order_merge_row_id_seq" OWNED BY "ods"."enriched_order_merge"."row_id";
ALTER SEQUENCE "ods"."incremental_order_merge_row_id_seq" OWNED BY "ods"."incremental_order_merge"."row_id";
ALTER SEQUENCE "ods"."orders_row_id_seq" OWNED BY "ods"."orders"."row_id";
ALTER SEQUENCE "ods"."policy_claim_daily_dlq_row_id_seq" OWNED BY "ods"."policy_claim_daily_dlq"."row_id";
ALTER SEQUENCE "ods"."policy_claim_daily_row_id_seq" OWNED BY "ods"."policy_claim_daily"."row_id";
ALTER SEQUENCE "ods"."policy_claim_dlq_row_id_seq" OWNED BY "ods"."policy_claim_dlq"."row_id";
ALTER SEQUENCE "ods"."policy_claim_row_id_seq" OWNED BY "ods"."policy_claim"."row_id";
ALTER SEQUENCE "ods"."silver_incremental_order_merge_row_id_seq" OWNED BY "ods"."silver_incremental_order_merge"."row_id";

ALTER TABLE ONLY "cp"."api_idempotency_log" ADD CONSTRAINT "api_idempotency_log_pkey" PRIMARY KEY (idempotency_key);
ALTER TABLE ONLY "cp"."artifact_catalogue" ADD CONSTRAINT "artifact_catalogue_pkey" PRIMARY KEY (artifact_id);
ALTER TABLE ONLY "cp"."dlq" ADD CONSTRAINT "dlq_pkey" PRIMARY KEY (dlq_id);
ALTER TABLE ONLY "cp"."edge_type" ADD CONSTRAINT "edge_type_pkey" PRIMARY KEY (edge_type);
ALTER TABLE ONLY "cp"."file_catalogue" ADD CONSTRAINT "file_catalogue_pkey" PRIMARY KEY (file_id);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "lineage_edge_pkey" PRIMARY KEY (lineage_edge_id);
ALTER TABLE ONLY "cp"."lineage_link" ADD CONSTRAINT "lineage_link_pkey" PRIMARY KEY (lineage_link_id);
ALTER TABLE ONLY "cp"."reconciliation_log" ADD CONSTRAINT "reconciliation_log_pkey" PRIMARY KEY (recon_id);
ALTER TABLE ONLY "cp"."run_log" ADD CONSTRAINT "run_log_pkey" PRIMARY KEY (run_id);
ALTER TABLE ONLY "cp"."run_stage_log" ADD CONSTRAINT "run_stage_log_pkey" PRIMARY KEY (stage_log_id);
ALTER TABLE ONLY "cp"."schema_contract" ADD CONSTRAINT "schema_contract_pkey" PRIMARY KEY (schema_contract_id);
ALTER TABLE ONLY "cp"."target_compaction_audit" ADD CONSTRAINT "target_compaction_audit_pkey" PRIMARY KEY (compaction_audit_id);
ALTER TABLE ONLY "cp"."workflow_package" ADD CONSTRAINT "workflow_package_pkey" PRIMARY KEY (workflow_package_id);
ALTER TABLE ONLY "cp"."workflow_package_version" ADD CONSTRAINT "workflow_package_version_pkey" PRIMARY KEY (workflow_package_version_id);
ALTER TABLE ONLY "ods"."business_date_order_merge" ADD CONSTRAINT "business_date_order_merge_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."business_date_order_summary" ADD CONSTRAINT "business_date_order_summary_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."customer_reference_silver" ADD CONSTRAINT "customer_reference_silver_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."customer_transaction" ADD CONSTRAINT "customer_transaction_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."customer_transaction_daily" ADD CONSTRAINT "customer_transaction_daily_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."enriched_order_merge" ADD CONSTRAINT "enriched_order_merge_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."incremental_order_merge" ADD CONSTRAINT "incremental_order_merge_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."orders" ADD CONSTRAINT "orders_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."policy_claim" ADD CONSTRAINT "policy_claim_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."policy_claim_daily" ADD CONSTRAINT "policy_claim_daily_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."policy_claim_daily_dlq" ADD CONSTRAINT "policy_claim_daily_dlq_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."policy_claim_dlq" ADD CONSTRAINT "policy_claim_dlq_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."silver_incremental_order_merge" ADD CONSTRAINT "silver_incremental_order_merge_pkey" PRIMARY KEY (row_id);
ALTER TABLE ONLY "ods"."target_visibility" ADD CONSTRAINT "target_visibility_pkey" PRIMARY KEY (visibility_id);
ALTER TABLE ONLY "cp"."artifact_catalogue" ADD CONSTRAINT "artifact_catalogue_artifact_type_uri_content_hash_key" UNIQUE (artifact_type, uri, content_hash);
ALTER TABLE ONLY "cp"."dataset_config" ADD CONSTRAINT "dataset_config_domain_dataset_key" UNIQUE (domain, dataset);
ALTER TABLE ONLY "cp"."file_catalogue" ADD CONSTRAINT "file_catalogue_md5_date_dataset_key" UNIQUE (file_md5, business_date, domain, dataset);
ALTER TABLE ONLY "cp"."schema_contract" ADD CONSTRAINT "schema_contract_domain_dataset_layer_schema_version_key" UNIQUE (domain, dataset, layer, schema_version);
ALTER TABLE ONLY "cp"."workflow_package" ADD CONSTRAINT "workflow_package_package_name_key" UNIQUE (package_name);
ALTER TABLE ONLY "cp"."workflow_package_version" ADD CONSTRAINT "workflow_package_version_workflow_package_id_version_key" UNIQUE (workflow_package_id, version);
ALTER TABLE ONLY "cp"."api_idempotency_log" ADD CONSTRAINT "api_idempotency_log_status_check" CHECK (status = ANY (ARRAY['processing'::text, 'completed'::text]));
ALTER TABLE ONLY "cp"."artifact_catalogue" ADD CONSTRAINT "artifact_catalogue_artifact_type_check" CHECK (artifact_type = ANY (ARRAY['raw_file'::text, 'curated_file'::text, 'silver_file'::text, 'canonical_file'::text, 'postgres_table'::text, 'workflow_package'::text, 'evidence_bundle'::text, 'report'::text, 'dlq_payload'::text, 'control_record'::text, 'other'::text]));
ALTER TABLE ONLY "cp"."artifact_catalogue" ADD CONSTRAINT "artifact_catalogue_storage_state_check" CHECK (storage_state = ANY (ARRAY['registered'::text, 'active'::text, 'inactive'::text, 'compacted'::text, 'archived'::text, 'deleted'::text]));
ALTER TABLE ONLY "cp"."artifact_catalogue" ADD CONSTRAINT "ck_artifact_catalogue_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."dataset_config" ADD CONSTRAINT "ck_dataset_config_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."dlq" ADD CONSTRAINT "ck_dlq_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."dlq" ADD CONSTRAINT "dlq_status_enum" CHECK (status = ANY (ARRAY['open'::text, 'under_review'::text, 'corrected'::text, 'replayed'::text, 'resolved'::text, 'rejected'::text]));
ALTER TABLE ONLY "cp"."dlq" ADD CONSTRAINT "record_count_non_negative" CHECK (record_count >= 0);
ALTER TABLE ONLY "cp"."edge_type" ADD CONSTRAINT "ck_edge_type_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."file_catalogue" ADD CONSTRAINT "ck_file_catalogue_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "ck_lineage_edge_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "edge_must_anchor" CHECK ((edge_type = ANY (ARRAY['quarantine'::text, 'orchestrates'::text, 'replay'::text])) OR source_file_id IS NOT NULL OR upstream_lineage_link_id IS NOT NULL);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "input_slot_non_negative" CHECK (input_slot >= 0);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "raw_edge_requires_source_file" CHECK (edge_type <> 'raw_to_curated'::text OR source_file_id IS NOT NULL);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "record_count_non_negative" CHECK (record_count >= 0);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "upstream_link_required_for_run_edges" CHECK ((edge_type <> ALL (ARRAY['curated_to_canonical'::text, 'merge_to_canonical'::text, 'canonical_to_sink'::text, 'detail_to_aggregate'::text])) OR upstream_lineage_link_id IS NOT NULL);
ALTER TABLE ONLY "cp"."lineage_link" ADD CONSTRAINT "ck_lineage_link_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."lineage_link" ADD CONSTRAINT "record_count_non_negative" CHECK (record_count >= 0);
ALTER TABLE ONLY "cp"."lineage_link" ADD CONSTRAINT "sink_type_iff_sink" CHECK ((edge_type = 'canonical_to_sink'::text) = (sink_type IS NOT NULL));
ALTER TABLE ONLY "cp"."lineage_link" ADD CONSTRAINT "target_ref_contract" CHECK (COALESCE(target_ref ->> 'path'::text, ''::text) <> ''::text AND COALESCE(target_ref ->> 'content_hash'::text, ''::text) <> ''::text AND COALESCE(target_ref ->> 'version'::text, ''::text) <> ''::text);
ALTER TABLE ONLY "cp"."reconciliation_log" ADD CONSTRAINT "accounted_count_non_negative" CHECK (accounted_count >= 0);
ALTER TABLE ONLY "cp"."reconciliation_log" ADD CONSTRAINT "ck_reconciliation_log_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."reconciliation_log" ADD CONSTRAINT "recon_internally_consistent" CHECK (discrepancy = (source_count - accounted_count) AND (status = 'ok'::text) = (discrepancy = 0) AND (status = 'breach'::text) = (discrepancy > 0) AND (status = 'double_count'::text) = (discrepancy < 0));
ALTER TABLE ONLY "cp"."reconciliation_log" ADD CONSTRAINT "source_count_non_negative" CHECK (source_count >= 0);
ALTER TABLE ONLY "cp"."reconciliation_log" ADD CONSTRAINT "status_enum" CHECK (status = ANY (ARRAY['ok'::text, 'breach'::text, 'double_count'::text]));
ALTER TABLE ONLY "cp"."run_log" ADD CONSTRAINT "ck_run_log_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."run_log" ADD CONSTRAINT "record_count_in_non_negative" CHECK (record_count_in IS NULL OR record_count_in >= 0);
ALTER TABLE ONLY "cp"."run_log" ADD CONSTRAINT "record_count_out_non_negative" CHECK (record_count_out IS NULL OR record_count_out >= 0);
ALTER TABLE ONLY "cp"."run_log" ADD CONSTRAINT "status_enum" CHECK (status = ANY (ARRAY['running'::text, 'succeeded'::text, 'failed'::text]));
ALTER TABLE ONLY "cp"."run_log" ADD CONSTRAINT "trigger_type_enum" CHECK (trigger_type = ANY (ARRAY['airflow'::text, 'manual'::text, 'replay'::text, 'dlq_drain'::text]));
ALTER TABLE ONLY "cp"."run_stage_log" ADD CONSTRAINT "attempt_positive" CHECK (attempt >= 1);
ALTER TABLE ONLY "cp"."run_stage_log" ADD CONSTRAINT "ck_run_stage_log_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."run_stage_log" ADD CONSTRAINT "record_count_in_non_negative" CHECK (record_count_in IS NULL OR record_count_in >= 0);
ALTER TABLE ONLY "cp"."run_stage_log" ADD CONSTRAINT "record_count_out_non_negative" CHECK (record_count_out IS NULL OR record_count_out >= 0);
ALTER TABLE ONLY "cp"."run_stage_log" ADD CONSTRAINT "status_enum" CHECK (status = ANY (ARRAY['running'::text, 'succeeded'::text, 'failed'::text]));
ALTER TABLE ONLY "cp"."schema_contract" ADD CONSTRAINT "ck_schema_contract_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."target_compaction_audit" ADD CONSTRAINT "ck_target_compaction_audit_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."target_compaction_audit" ADD CONSTRAINT "target_compaction_audit_rows_deleted_check" CHECK (rows_deleted >= 0);
ALTER TABLE ONLY "cp"."workflow_package" ADD CONSTRAINT "ck_workflow_package_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."workflow_package_version" ADD CONSTRAINT "ck_workflow_package_version_additional_info_object" CHECK (jsonb_typeof(additional_info) = 'object'::text);
ALTER TABLE ONLY "cp"."workflow_package_version" ADD CONSTRAINT "workflow_package_version_status_check" CHECK (status = ANY (ARRAY['draft'::text, 'approved'::text, 'active'::text, 'retired'::text]));
ALTER TABLE ONLY "ods"."business_date_order_merge" ADD CONSTRAINT "ods_business_date_order_merge_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."business_date_order_summary" ADD CONSTRAINT "ods_business_date_order_summary_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."customer_reference_silver" ADD CONSTRAINT "ods_customer_reference_silver_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."customer_transaction" ADD CONSTRAINT "ods_customer_transaction_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."customer_transaction_daily" ADD CONSTRAINT "ods_customer_transaction_daily_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."enriched_order_merge" ADD CONSTRAINT "ods_enriched_order_merge_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."incremental_order_merge" ADD CONSTRAINT "ods_incremental_order_merge_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."orders" ADD CONSTRAINT "ods_orders_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."policy_claim" ADD CONSTRAINT "ods_policy_claim_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."policy_claim_daily" ADD CONSTRAINT "ods_policy_claim_daily_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."policy_claim_daily_dlq" ADD CONSTRAINT "ods_policy_claim_daily_dlq_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."policy_claim_dlq" ADD CONSTRAINT "ods_policy_claim_dlq_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."silver_incremental_order_merge" ADD CONSTRAINT "ods_silver_incremental_order_merge_link_mirror_consistent" CHECK (_ods_output_link_id IS NULL OR _ods_lineage_link_id IS NULL OR _ods_output_link_id = _ods_lineage_link_id);
ALTER TABLE ONLY "ods"."target_visibility" ADD CONSTRAINT "inactive_has_deactivated_at" CHECK (status = 'Y'::bpchar OR deactivated_at IS NOT NULL);
ALTER TABLE ONLY "ods"."target_visibility" ADD CONSTRAINT "target_visibility_status_check" CHECK (status = ANY (ARRAY['Y'::bpchar, 'N'::bpchar]));
ALTER TABLE ONLY "cp"."artifact_catalogue" ADD CONSTRAINT "artifact_catalogue_output_link_id_fkey" FOREIGN KEY (output_link_id) REFERENCES cp.lineage_link(lineage_link_id) ON DELETE SET NULL;
ALTER TABLE ONLY "cp"."artifact_catalogue" ADD CONSTRAINT "artifact_catalogue_producer_run_id_fkey" FOREIGN KEY (producer_run_id) REFERENCES cp.run_log(run_id) ON DELETE SET NULL;
ALTER TABLE ONLY "cp"."artifact_catalogue" ADD CONSTRAINT "artifact_catalogue_source_file_id_fkey" FOREIGN KEY (source_file_id) REFERENCES cp.file_catalogue(file_id) ON DELETE SET NULL;
ALTER TABLE ONLY "cp"."artifact_catalogue" ADD CONSTRAINT "artifact_catalogue_workflow_package_version_id_fkey" FOREIGN KEY (workflow_package_version_id) REFERENCES cp.workflow_package_version(workflow_package_version_id) ON DELETE SET NULL;
ALTER TABLE ONLY "cp"."dlq" ADD CONSTRAINT "dlq_quarantine_output_link_id_fkey" FOREIGN KEY (quarantine_output_link_id) REFERENCES cp.lineage_link(lineage_link_id) ON DELETE SET NULL;
ALTER TABLE ONLY "cp"."dlq" ADD CONSTRAINT "dlq_replay_run_id_fkey" FOREIGN KEY (replay_run_id) REFERENCES cp.run_log(run_id);
ALTER TABLE ONLY "cp"."dlq" ADD CONSTRAINT "dlq_resolved_by_output_link_id_fkey" FOREIGN KEY (resolved_by_output_link_id) REFERENCES cp.lineage_link(lineage_link_id) ON DELETE SET NULL;
ALTER TABLE ONLY "cp"."dlq" ADD CONSTRAINT "dlq_resolved_by_run_id_fkey" FOREIGN KEY (resolved_by_run_id) REFERENCES cp.run_log(run_id) ON DELETE SET NULL;
ALTER TABLE ONLY "cp"."dlq" ADD CONSTRAINT "dlq_run_id_fkey" FOREIGN KEY (run_id) REFERENCES cp.run_log(run_id);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "lineage_edge_edge_type_fkey" FOREIGN KEY (edge_type) REFERENCES cp.edge_type(edge_type);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "lineage_edge_lineage_link_id_fkey" FOREIGN KEY (lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "lineage_edge_source_file_id_fkey" FOREIGN KEY (source_file_id) REFERENCES cp.file_catalogue(file_id);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "lineage_edge_upstream_lineage_link_id_fkey" FOREIGN KEY (upstream_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "cp"."lineage_edge" ADD CONSTRAINT "lineage_edge_upstream_run_id_fkey" FOREIGN KEY (upstream_run_id) REFERENCES cp.run_log(run_id);
ALTER TABLE ONLY "cp"."lineage_link" ADD CONSTRAINT "lineage_link_consumer_run_id_fkey" FOREIGN KEY (consumer_run_id) REFERENCES cp.run_log(run_id);
ALTER TABLE ONLY "cp"."lineage_link" ADD CONSTRAINT "lineage_link_edge_type_fkey" FOREIGN KEY (edge_type) REFERENCES cp.edge_type(edge_type);
ALTER TABLE ONLY "cp"."reconciliation_log" ADD CONSTRAINT "reconciliation_log_run_id_fkey" FOREIGN KEY (run_id) REFERENCES cp.run_log(run_id);
ALTER TABLE ONLY "cp"."run_log" ADD CONSTRAINT "run_log_file_id_fkey" FOREIGN KEY (file_id) REFERENCES cp.file_catalogue(file_id);
ALTER TABLE ONLY "cp"."run_log" ADD CONSTRAINT "run_log_replay_of_run_id_fkey" FOREIGN KEY (replay_of_run_id) REFERENCES cp.run_log(run_id);
ALTER TABLE ONLY "cp"."run_log" ADD CONSTRAINT "run_log_workflow_package_version_id_fkey" FOREIGN KEY (workflow_package_version_id) REFERENCES cp.workflow_package_version(workflow_package_version_id);
ALTER TABLE ONLY "cp"."run_stage_log" ADD CONSTRAINT "run_stage_log_run_id_fkey" FOREIGN KEY (run_id) REFERENCES cp.run_log(run_id);
ALTER TABLE ONLY "cp"."target_compaction_audit" ADD CONSTRAINT "target_compaction_audit_compaction_run_id_fkey" FOREIGN KEY (compaction_run_id) REFERENCES cp.run_log(run_id) ON DELETE CASCADE;
ALTER TABLE ONLY "cp"."target_compaction_audit" ADD CONSTRAINT "target_compaction_audit_inactive_output_link_id_fkey" FOREIGN KEY (inactive_output_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "cp"."workflow_package_version" ADD CONSTRAINT "workflow_package_version_workflow_package_id_fkey" FOREIGN KEY (workflow_package_id) REFERENCES cp.workflow_package(workflow_package_id) ON DELETE CASCADE;
ALTER TABLE ONLY "ods"."business_date_order_merge" ADD CONSTRAINT "business_date_order_merge__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."business_date_order_merge" ADD CONSTRAINT "business_date_order_merge__ods_source_file_id_fkey" FOREIGN KEY (_ods_source_file_id) REFERENCES cp.file_catalogue(file_id);
ALTER TABLE ONLY "ods"."business_date_order_summary" ADD CONSTRAINT "business_date_order_summary__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."business_date_order_summary" ADD CONSTRAINT "business_date_order_summary__ods_source_file_id_fkey" FOREIGN KEY (_ods_source_file_id) REFERENCES cp.file_catalogue(file_id);
ALTER TABLE ONLY "ods"."customer_reference_silver" ADD CONSTRAINT "customer_reference_silver__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."customer_reference_silver" ADD CONSTRAINT "customer_reference_silver__ods_source_file_id_fkey" FOREIGN KEY (_ods_source_file_id) REFERENCES cp.file_catalogue(file_id);
ALTER TABLE ONLY "ods"."customer_transaction" ADD CONSTRAINT "customer_transaction__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."customer_transaction_daily" ADD CONSTRAINT "customer_transaction_daily__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."enriched_order_merge" ADD CONSTRAINT "enriched_order_merge__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."enriched_order_merge" ADD CONSTRAINT "enriched_order_merge__ods_source_file_id_fkey" FOREIGN KEY (_ods_source_file_id) REFERENCES cp.file_catalogue(file_id);
ALTER TABLE ONLY "ods"."incremental_order_merge" ADD CONSTRAINT "incremental_order_merge__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."incremental_order_merge" ADD CONSTRAINT "incremental_order_merge__ods_source_file_id_fkey" FOREIGN KEY (_ods_source_file_id) REFERENCES cp.file_catalogue(file_id);
ALTER TABLE ONLY "ods"."orders" ADD CONSTRAINT "orders__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."policy_claim" ADD CONSTRAINT "policy_claim__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."policy_claim_daily" ADD CONSTRAINT "policy_claim_daily__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."policy_claim_daily_dlq" ADD CONSTRAINT "policy_claim_daily_dlq__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."policy_claim_dlq" ADD CONSTRAINT "policy_claim_dlq__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."silver_incremental_order_merge" ADD CONSTRAINT "silver_incremental_order_merge__ods_lineage_link_id_fkey" FOREIGN KEY (_ods_lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id);
ALTER TABLE ONLY "ods"."silver_incremental_order_merge" ADD CONSTRAINT "silver_incremental_order_merge__ods_source_file_id_fkey" FOREIGN KEY (_ods_source_file_id) REFERENCES cp.file_catalogue(file_id);
ALTER TABLE ONLY "ods"."target_visibility" ADD CONSTRAINT "target_visibility_lineage_link_id_fkey" FOREIGN KEY (lineage_link_id) REFERENCES cp.lineage_link(lineage_link_id) ON DELETE CASCADE;
ALTER TABLE ONLY "ods"."target_visibility" ADD CONSTRAINT "target_visibility_producer_run_id_fkey" FOREIGN KEY (producer_run_id) REFERENCES cp.run_log(run_id) ON DELETE CASCADE;
ALTER TABLE ONLY "ods"."target_visibility" ADD CONSTRAINT "target_visibility_superseded_by_fkey" FOREIGN KEY (superseded_by) REFERENCES target_visibility(visibility_id) ON DELETE SET NULL;

CREATE OR REPLACE VIEW "cp"."input_edge" AS
 SELECT lineage_edge.lineage_edge_id AS input_edge_id,
    lineage_edge.lineage_link_id AS output_link_id,
    lineage_edge.upstream_run_id,
    lineage_edge.upstream_lineage_link_id AS upstream_output_link_id,
    lineage_edge.source_file_id,
    lineage_edge.input_slot,
    lineage_edge.edge_type,
    lineage_edge.source_ref,
    lineage_edge.record_count
   FROM cp.lineage_edge
;

CREATE OR REPLACE VIEW "cp"."output_link" AS
 SELECT lineage_link.lineage_link_id AS output_link_id,
    lineage_link.consumer_run_id,
    lineage_link.edge_type,
    lineage_link.sink_type,
    lineage_link.target_ref,
    lineage_link.transform_version,
    lineage_link.record_count,
    lineage_link.created_at
   FROM cp.lineage_link
;

CREATE OR REPLACE VIEW "cp"."v_provenance" AS
 WITH RECURSIVE walk AS (
         SELECT l.lineage_link_id,
            e.lineage_edge_id,
            e.upstream_run_id,
            e.upstream_lineage_link_id,
            e.source_file_id,
            e.edge_type,
            l.consumer_run_id
           FROM cp.lineage_link l
             JOIN cp.lineage_edge e ON e.lineage_link_id = l.lineage_link_id
             JOIN cp.edge_type t ON t.edge_type = e.edge_type AND t.is_provenance
        UNION ALL
         SELECT pl.lineage_link_id,
            pe.lineage_edge_id,
            pe.upstream_run_id,
            pe.upstream_lineage_link_id,
            pe.source_file_id,
            pe.edge_type,
            pl.consumer_run_id
           FROM walk w
             JOIN cp.lineage_link pl ON pl.lineage_link_id = w.upstream_lineage_link_id
             JOIN cp.lineage_edge pe ON pe.lineage_link_id = pl.lineage_link_id
             JOIN cp.edge_type t ON t.edge_type = pe.edge_type AND t.is_provenance
        ) CYCLE lineage_link_id SET is_cycle USING path
 SELECT walk.lineage_link_id,
    walk.lineage_edge_id,
    walk.upstream_run_id,
    walk.source_file_id,
    walk.edge_type,
    walk.consumer_run_id,
    walk.is_cycle
   FROM walk
;

CREATE OR REPLACE VIEW "cp"."v_run_inputs" AS
 SELECT r.run_id,
    r.workflow_run_id,
    r.pipeline_type,
    r.domain,
    r.dataset,
    r.business_date,
    r.status AS run_status,
    ie.input_edge_id,
    ie.output_link_id,
    ie.input_slot,
    ie.edge_type AS input_edge_type,
    ie.record_count AS input_record_count,
    ie.source_ref AS input_source_ref,
        CASE
            WHEN ie.source_file_id IS NOT NULL THEN 'raw_file'::text
            WHEN ie.upstream_output_link_id IS NOT NULL THEN 'output_link'::text
            ELSE 'unknown'::text
        END AS input_reference_type,
    COALESCE(ie.source_file_id::text, ie.upstream_output_link_id::text) AS input_reference_id,
    ie.source_file_id,
    ie.upstream_output_link_id,
    ie.upstream_run_id,
        CASE
            WHEN ie.source_file_id IS NOT NULL THEN f.s3_raw_path
            ELSE upstream_ol.target_ref ->> 'path'::text
        END AS input_path,
        CASE
            WHEN ie.source_file_id IS NOT NULL THEN f.file_md5
            ELSE upstream_ol.target_ref ->> 'content_hash'::text
        END AS input_content_hash,
        CASE
            WHEN ie.source_file_id IS NOT NULL THEN f.dataset
            ELSE upstream_run.dataset
        END AS input_dataset,
        CASE
            WHEN ie.source_file_id IS NOT NULL THEN f.domain
            ELSE upstream_run.domain
        END AS input_domain,
        CASE
            WHEN ie.source_file_id IS NOT NULL THEN f.business_date
            ELSE upstream_run.business_date
        END AS input_business_date,
    upstream_run.pipeline_type AS upstream_pipeline_type,
    upstream_ol.edge_type AS upstream_output_edge_type,
    COALESCE(ie.source_ref ->> 'input_role'::text, ie.source_ref ->> 'role'::text, ie.source_ref ->> 'dataset'::text, ie.source_ref ->> 'layer'::text,
        CASE
            WHEN ie.input_slot IS NOT NULL THEN 'slot_'::text || ie.input_slot::text
            ELSE NULL::text
        END) AS input_role
   FROM cp.input_edge ie
     JOIN cp.output_link ol ON ol.output_link_id = ie.output_link_id
     JOIN cp.run_log r ON r.run_id = ol.consumer_run_id
     LEFT JOIN cp.file_catalogue f ON f.file_id = ie.source_file_id
     LEFT JOIN cp.output_link upstream_ol ON upstream_ol.output_link_id = ie.upstream_output_link_id
     LEFT JOIN cp.run_log upstream_run ON upstream_run.run_id = upstream_ol.consumer_run_id
;

CREATE OR REPLACE VIEW "cp"."v_run_io" AS
 SELECT o.run_id,
    o.workflow_run_id,
    o.pipeline_type,
    o.domain,
    o.dataset,
    o.business_date,
    o.run_status,
    o.output_link_id,
    o.output_edge_type,
    o.output_sink_type,
    o.output_kind,
    o.output_layer,
    o.output_schema,
    o.output_table,
    o.output_format,
    o.output_path,
    o.output_content_hash,
    o.output_version,
    o.output_record_count,
    o.transform_version,
    o.output_created_at,
    i.input_edge_id,
    i.input_slot,
    i.input_edge_type,
    i.input_reference_type,
    i.input_reference_id,
    i.input_role,
    i.input_path,
    i.input_content_hash,
    i.input_domain,
    i.input_dataset,
    i.input_business_date,
    i.upstream_run_id,
    i.upstream_output_link_id,
    i.upstream_pipeline_type,
    i.upstream_output_edge_type,
    i.source_file_id,
    i.input_record_count,
    i.input_source_ref
   FROM cp.v_run_outputs o
     LEFT JOIN cp.v_run_inputs i ON i.output_link_id = o.output_link_id
;

CREATE OR REPLACE VIEW "cp"."v_run_outputs" AS
 SELECT r.run_id,
    r.workflow_run_id,
    r.pipeline_type,
    r.domain,
    r.dataset,
    r.business_date,
    r.status AS run_status,
    r.record_count_in AS run_record_count_in,
    r.record_count_out AS run_record_count_out,
    ol.output_link_id,
    ol.edge_type AS output_edge_type,
    ol.sink_type AS output_sink_type,
    ol.target_ref AS output_ref,
    ol.target_ref ->> 'path'::text AS output_path,
    ol.target_ref ->> 'content_hash'::text AS output_content_hash,
    NULLIF(ol.target_ref ->> 'version'::text, ''::text)::integer AS output_version,
    ol.target_ref ->> 'kind'::text AS output_kind,
    ol.target_ref ->> 'layer'::text AS output_layer,
    ol.target_ref ->> 'schema'::text AS output_schema,
    ol.target_ref ->> 'table'::text AS output_table,
    ol.target_ref ->> 'format'::text AS output_format,
    ol.transform_version,
    ol.record_count AS output_record_count,
    ol.created_at AS output_created_at
   FROM cp.output_link ol
     JOIN cp.run_log r ON r.run_id = ol.consumer_run_id
;

CREATE OR REPLACE VIEW "ods"."v_orders_active" AS
 SELECT o.row_id,
    o.payload,
    o._ods_workflow_run_id,
    o._ods_lineage_link_id,
    o._ods_source_file_id
   FROM orders o
     JOIN target_visibility tv ON tv.lineage_link_id = o._ods_lineage_link_id AND (tv.file_id IS NULL OR tv.file_id = o._ods_source_file_id)
  WHERE tv.domain = 'sales'::text AND tv.dataset = 'orders'::text AND tv.target_name = 'ods.orders'::text AND tv.status = 'Y'::bpchar
;

CREATE OR REPLACE FUNCTION cp.activate_target_visibility(p_domain text, p_dataset text, p_business_date date, p_sink_type text, p_target_name text, p_file_id uuid, p_lineage_link_id uuid, p_producer_run_id uuid, p_workflow_run_id text, p_replacement_scope text DEFAULT 'slice'::text, p_replacement_key text DEFAULT NULL::text, p_reason text DEFAULT NULL::text, p_supersede boolean DEFAULT true)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_link_run    uuid;
    v_run_status  text;
    v_key         text;
    v_existing    uuid;
    v_prior       uuid;
    v_priors      uuid[];   -- slice-scope: ALL prior active rows for the slice
    v_recon_ok    text;     -- status of the authoritative graph-derived recon row
    v_recon_type  text;     -- which check it was (for the error message)
    v_new         uuid;
BEGIN
    -- 1. Verify the link exists AND belongs to the producer run.
    SELECT consumer_run_id INTO v_link_run
      FROM cp.lineage_link WHERE lineage_link_id = p_lineage_link_id;
    IF v_link_run IS NULL THEN
        RAISE EXCEPTION 'activate_target_visibility: no lineage_link %', p_lineage_link_id;
    END IF;
    IF v_link_run <> p_producer_run_id THEN
        RAISE EXCEPTION
            'activate_target_visibility: link % belongs to run %, not producer run %',
            p_lineage_link_id, v_link_run, p_producer_run_id;
    END IF;

    -- 2. Verify the producer run reached 'succeeded'. No failed/partial run may
    --    become business-active (§8). [PRESERVED]
    SELECT status INTO v_run_status FROM cp.run_log WHERE run_id = p_producer_run_id;
    IF v_run_status IS DISTINCT FROM 'succeeded' THEN
        RAISE EXCEPTION
            'activate_target_visibility: producer run % is % (must be succeeded)',
            p_producer_run_id, coalesce(v_run_status, '<missing>');
    END IF;

    -- 4. Resolve the default replacement_key BEFORE the idempotency probe so the
    --    probe keys on the same scope/key the insert would use. [PRESERVED]
    v_key := coalesce(
        p_replacement_key,
        p_domain || '/' || p_dataset || '/' || p_business_date::text);

    -- 6 (idempotent retry, §6/§7 step 6): if an ACTIVE row already exists for this
    --    SAME lineage_link_id in this scope/key, return it — do not create a 2nd.
    --    [PRESERVED] (append_only intentionally uses a unique-per-append key, so
    --    this probe never collapses two distinct appends.)
    SELECT visibility_id INTO v_existing
      FROM ods.target_visibility
     WHERE lineage_link_id = p_lineage_link_id
       AND status = 'Y'
       AND replacement_scope = p_replacement_scope
       AND replacement_key = v_key;
    IF v_existing IS NOT NULL THEN
        RETURN v_existing;
    END IF;

    -- 3. Verify graph-derived reconciliation for this link/run is 'ok' (the sink
    --    is row materialized). [PRESERVED VERBATIM — the recon/visibility gate.]
    SELECT status, check_type INTO v_recon_ok, v_recon_type
      FROM cp.reconciliation_log
     WHERE check_type = 'sink_link'
       AND metrics->>'lineage_link_id' = p_lineage_link_id::text
     ORDER BY recon_id DESC
     LIMIT 1;
    IF v_recon_ok IS NULL THEN
        SELECT status, check_type INTO v_recon_ok, v_recon_type
          FROM cp.reconciliation_log
         WHERE run_id = p_producer_run_id
           AND check_type = 'sink_graph'
         ORDER BY recon_id DESC
         LIMIT 1;
    END IF;
    IF v_recon_ok IS NULL THEN
        RAISE EXCEPTION
            'activate_target_visibility: no graph-derived sink reconciliation for '
            'link % / run % — cannot confirm row-materialized sink',
            p_lineage_link_id, p_producer_run_id;
    END IF;
    IF v_recon_ok <> 'ok' THEN
        RAISE EXCEPTION
            'activate_target_visibility: reconciliation (%) for link %/run % is % '
            '(must be ok) — refusing to activate',
            v_recon_type, p_lineage_link_id, p_producer_run_id, v_recon_ok;
    END IF;

    -- ============================ DEACTIVATION ============================ --
    -- The scope decides WHICH prior active rows this activation supersedes.
    IF NOT p_supersede THEN
        -- append_only: add WITHOUT superseding anything. No prior row changes.
        -- The caller supplies a per-append-unique replacement_key so the partial
        -- unique active index (one Y per scope/key) is not violated.
        v_priors := ARRAY[]::uuid[];

    ELSIF p_replacement_scope = 'slice' THEN
        -- slice: supersede the WHOLE slice. Deactivate EVERY currently-active row
        -- for (domain,dataset,business_date,sink_type,target_name) regardless of
        -- its own replacement_scope/replacement_key (the original load may have
        -- activated MANY per-business_key Y rows). Capture them BEFORE inserting
        -- so the partial unique index is clear for the slice's new Y.
        SELECT array_agg(visibility_id) INTO v_priors
          FROM ods.target_visibility
         WHERE domain = p_domain AND dataset = p_dataset
           AND business_date = p_business_date AND sink_type = p_sink_type
           AND target_name = p_target_name
           AND status = 'Y';
        v_priors := coalesce(v_priors, ARRAY[]::uuid[]);
        IF array_length(v_priors, 1) IS NOT NULL THEN
            UPDATE ods.target_visibility
               SET status = 'N', deactivated_at = clock_timestamp()
             WHERE visibility_id = ANY(v_priors);
        END IF;

    ELSE
        -- business_key / file / the default single-key path [PRESERVED VERBATIM]:
        -- deactivate ONLY the one prior active row for the SAME scope/key.
        SELECT visibility_id INTO v_prior
          FROM ods.target_visibility
         WHERE domain = p_domain AND dataset = p_dataset
           AND business_date = p_business_date AND sink_type = p_sink_type
           AND target_name = p_target_name
           AND replacement_scope = p_replacement_scope
           AND replacement_key = v_key
           AND status = 'Y';
        IF v_prior IS NOT NULL THEN
            UPDATE ods.target_visibility
               SET status = 'N', deactivated_at = clock_timestamp()
             WHERE visibility_id = v_prior;
            v_priors := ARRAY[v_prior];
        ELSE
            v_priors := ARRAY[]::uuid[];
        END IF;
    END IF;

    -- §6 ordering: prior rows deactivated ABOVE (index cleared); now insert the
    -- new active row, THEN stamp every superseded prior's superseded_by at it.
    INSERT INTO ods.target_visibility (
        domain, dataset, business_date, sink_type, target_name,
        file_id, lineage_link_id, producer_run_id, workflow_run_id,
        replacement_scope, replacement_key, status, reason)
    VALUES (
        p_domain, p_dataset, p_business_date, p_sink_type, p_target_name,
        p_file_id, p_lineage_link_id, p_producer_run_id, p_workflow_run_id,
        p_replacement_scope, v_key, 'Y', p_reason)
    RETURNING visibility_id INTO v_new;

    IF array_length(v_priors, 1) IS NOT NULL THEN
        UPDATE ods.target_visibility
           SET superseded_by = v_new
         WHERE visibility_id = ANY(v_priors);
    END IF;

    RETURN v_new;
END $function$

CREATE OR REPLACE FUNCTION cp.active_workflow_package_version(p_package_name text)
 RETURNS uuid
 LANGUAGE sql
 STABLE
AS $function$
    SELECT wpv.workflow_package_version_id
    FROM cp.workflow_package wp
    JOIN cp.workflow_package_version wpv
      ON wpv.workflow_package_id = wp.workflow_package_id
    WHERE wp.package_name = p_package_name
      AND wpv.status = 'active'
    ORDER BY wpv.activated_at DESC NULLS LAST, wpv.created_at DESC
    LIMIT 1
$function$

CREATE OR REPLACE FUNCTION cp.artifact_detail(p_artifact_id uuid)
 RETURNS TABLE(artifact_id text, artifact_type text, artifact_role text, domain text, dataset text, business_date text, uri text, content_hash text, format text, storage_state text, workflow_run_id text, producer_run_id text, output_link_id text, source_file_id text, workflow_package_version_id text, metadata jsonb, created_at text, updated_at text)
 LANGUAGE sql
 STABLE
AS $function$
    SELECT a.artifact_id::text,
           a.artifact_type,
           a.artifact_role,
           a.domain,
           a.dataset,
           a.business_date::text,
           a.uri,
           a.content_hash,
           a.format,
           a.storage_state,
           a.workflow_run_id,
           a.producer_run_id::text,
           a.output_link_id::text,
           a.source_file_id::text,
           a.workflow_package_version_id::text,
           a.metadata,
           a.created_at::text,
           a.updated_at::text
    FROM cp.artifact_catalogue a
    WHERE a.artifact_id = p_artifact_id;
$function$

CREATE OR REPLACE FUNCTION cp.backfill_artifact_catalogue()
 RETURNS integer
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_count INTEGER := 0;
    r RECORD;
BEGIN
    FOR r IN
        SELECT file_id, s3_raw_path, file_md5, business_date, state, domain, dataset
        FROM cp.file_catalogue
    LOOP
        PERFORM cp.register_artifact(
            'raw_file',
            'source_file',
            r.domain,
            r.dataset,
            r.business_date,
            r.s3_raw_path,
            r.file_md5,
            NULL,
            CASE WHEN r.state = 'loaded' THEN 'active' ELSE 'registered' END,
            NULL,
            NULL,
            NULL,
            r.file_id,
            NULL,
            jsonb_build_object('backfilled', true, 'file_state', r.state)
        );
        v_count := v_count + 1;
    END LOOP;

    FOR r IN
        SELECT lineage_link_id, edge_type, target_ref, record_count, sink_type, transform_version
        FROM cp.lineage_link
        WHERE target_ref ? 'path'
          AND target_ref ? 'content_hash'
    LOOP
        PERFORM cp.register_output_artifact(
            r.lineage_link_id,
            CASE WHEN r.sink_type = 'postgres' THEN 'postgres_table' ELSE NULL END,
            r.edge_type,
            r.target_ref,
            r.record_count,
            r.sink_type,
            r.transform_version,
            jsonb_build_object('backfilled', true)
        );
        v_count := v_count + 1;
    END LOOP;

    FOR r IN
        SELECT workflow_package_version_id
        FROM cp.workflow_package_version
    LOOP
        PERFORM cp.register_workflow_package_artifact(
            r.workflow_package_version_id,
            jsonb_build_object('backfilled', true)
        );
        v_count := v_count + 1;
    END LOOP;

    RETURN v_count;
END $function$

CREATE OR REPLACE FUNCTION cp.bind_workflow_package_version(p_workflow_run_id text, p_workflow_package_version_id uuid)
 RETURNS integer
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_count integer;
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM cp.workflow_package_version
        WHERE workflow_package_version_id = p_workflow_package_version_id
    ) THEN
        RAISE EXCEPTION 'workflow package version % not found', p_workflow_package_version_id;
    END IF;

    UPDATE cp.run_log
    SET workflow_package_version_id = p_workflow_package_version_id
    WHERE workflow_run_id = p_workflow_run_id;

    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END $function$

CREATE OR REPLACE FUNCTION cp.dashboard_airflow_lookup(p_dag_id text, p_dag_run_id text)
 RETURNS TABLE(workflow_run_id text, run_id uuid, pipeline_type text, dataset text, status text, orchestrator_type text, orchestrator_dag_id text, orchestrator_run_id text, orchestrator_task_id text, started_at timestamp with time zone, finished_at timestamp with time zone)
 LANGUAGE plpgsql
 STABLE
AS $function$
BEGIN
    IF p_dag_run_id IS NULL THEN
        RAISE EXCEPTION 'dashboard_airflow_lookup: dag_run_id is required'
            USING ERRCODE = 'P0001',
                  HINT = 'Pass the Airflow dag_run_id (cp.run_log.orchestrator_run_id).';
    END IF;

    RETURN QUERY
    SELECT
        r.workflow_run_id,
        r.run_id,
        r.pipeline_type,
        r.dataset,
        r.status,
        r.orchestrator_type,
        r.orchestrator_dag_id,
        r.orchestrator_run_id,
        r.orchestrator_task_id,
        r.started_at,
        r.finished_at
    FROM cp.run_log r
    WHERE r.orchestrator_run_id = p_dag_run_id
      AND (p_dag_id IS NULL OR r.orchestrator_dag_id = p_dag_id)
    ORDER BY r.started_at, r.pipeline_type, r.dataset, r.run_id;
END $function$

CREATE OR REPLACE FUNCTION cp.dashboard_artifact_catalogue(p_workflow_run_ids text[] DEFAULT NULL::text[], p_run_ids uuid[] DEFAULT NULL::uuid[], p_link_ids uuid[] DEFAULT NULL::uuid[], p_file_ids uuid[] DEFAULT NULL::uuid[], p_package_ids uuid[] DEFAULT NULL::uuid[])
 RETURNS TABLE(artifact_id text, artifact_type text, artifact_role text, domain text, dataset text, business_date text, uri text, content_hash text, format text, storage_state text, workflow_run_id text, producer_run_id text, output_link_id text, source_file_id text, workflow_package_version_id text, metadata jsonb, created_at text, updated_at text)
 LANGUAGE sql
 STABLE
AS $function$
    SELECT a.artifact_id::text,
           a.artifact_type,
           a.artifact_role,
           a.domain,
           a.dataset,
           a.business_date::text,
           a.uri,
           a.content_hash,
           a.format,
           a.storage_state,
           a.workflow_run_id,
           a.producer_run_id::text,
           a.output_link_id::text,
           a.source_file_id::text,
           a.workflow_package_version_id::text,
           a.metadata,
           a.created_at::text,
           a.updated_at::text
    FROM cp.artifact_catalogue a
    WHERE (p_workflow_run_ids IS NOT NULL AND a.workflow_run_id = ANY(p_workflow_run_ids))
       OR (p_run_ids IS NOT NULL AND a.producer_run_id = ANY(p_run_ids))
       OR (p_link_ids IS NOT NULL AND a.output_link_id = ANY(p_link_ids))
       OR (p_file_ids IS NOT NULL AND a.source_file_id = ANY(p_file_ids))
       OR (p_package_ids IS NOT NULL AND a.workflow_package_version_id = ANY(p_package_ids))
    ORDER BY a.created_at, a.artifact_type, a.uri;
$function$

CREATE OR REPLACE FUNCTION cp.dashboard_file_impact(p_file_id uuid)
 RETURNS TABLE(output_link_id uuid, edge_type text, consumer_run_id uuid, workflow_run_id text, pipeline_type text, dataset text, business_date date, run_status text, record_count bigint, target_ref jsonb)
 LANGUAGE plpgsql
 STABLE
AS $function$
BEGIN
    IF p_file_id IS NULL THEN
        RAISE EXCEPTION 'dashboard_file_impact: file_id is required'
            USING ERRCODE = 'P0001',
                  HINT = 'Pass a cp.file_catalogue.file_id.';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM cp.file_catalogue fc WHERE fc.file_id = p_file_id) THEN
        RAISE EXCEPTION 'dashboard_file_impact: file_id % not found', p_file_id
            USING ERRCODE = 'P0001',
                  HINT = 'Query cp.file_catalogue for available file ids.';
    END IF;

    RETURN QUERY
    WITH RECURSIVE impact AS (
        -- anchor: every link whose OWN edge derived directly from this raw file.
        SELECT DISTINCT e.lineage_link_id
        FROM cp.lineage_edge e
        WHERE e.source_file_id = p_file_id
      UNION ALL
        -- recurse DOWNSTREAM: any link whose edge names an in-set link as its
        -- exact upstream output (link->link adjacency).
        SELECT de.lineage_link_id
        FROM impact i
        JOIN cp.lineage_edge de ON de.upstream_lineage_link_id = i.lineage_link_id
    )
    CYCLE lineage_link_id SET is_cycle USING path
    SELECT
        ol.output_link_id,
        ol.edge_type,
        ol.consumer_run_id,
        r.workflow_run_id,
        r.pipeline_type,
        r.dataset,
        r.business_date,
        r.status,
        ol.record_count,
        ol.target_ref
    FROM cp.output_link ol
    JOIN cp.run_log r ON r.run_id = ol.consumer_run_id
    WHERE ol.output_link_id IN (SELECT DISTINCT lineage_link_id FROM impact)
    ORDER BY r.started_at, ol.created_at, ol.output_link_id;
END $function$

CREATE OR REPLACE FUNCTION cp.dashboard_file_usage(p_file_id uuid)
 RETURNS TABLE(input_edge_id uuid, output_link_id uuid, edge_type text, consumer_run_id uuid, workflow_run_id text, pipeline_type text, dataset text, business_date date, run_status text, record_count bigint, target_ref jsonb)
 LANGUAGE plpgsql
 STABLE
AS $function$
BEGIN
    IF p_file_id IS NULL THEN
        RAISE EXCEPTION 'dashboard_file_usage: file_id is required'
            USING ERRCODE = 'P0001',
                  HINT = 'Pass a cp.file_catalogue.file_id.';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM cp.file_catalogue fc WHERE fc.file_id = p_file_id) THEN
        RAISE EXCEPTION 'dashboard_file_usage: file_id % not found', p_file_id
            USING ERRCODE = 'P0001',
                  HINT = 'Query cp.file_catalogue for available file ids.';
    END IF;

    RETURN QUERY
    SELECT
        ie.input_edge_id,
        ol.output_link_id,
        ie.edge_type,
        ol.consumer_run_id,
        r.workflow_run_id,
        r.pipeline_type,
        r.dataset,
        r.business_date,
        r.status,
        ie.record_count,
        ol.target_ref
    FROM cp.input_edge ie
    JOIN cp.output_link ol ON ol.output_link_id = ie.output_link_id
    JOIN cp.run_log r ON r.run_id = ol.consumer_run_id
    WHERE ie.source_file_id = p_file_id
    ORDER BY r.started_at, ol.created_at, ie.input_edge_id;
END $function$

CREATE OR REPLACE FUNCTION cp.dashboard_output_trace(p_output_link_id uuid)
 RETURNS TABLE(hop integer, edge_type text, output_link_id uuid, consumer_run_id uuid, pipeline_type text, dataset text, upstream_run_id uuid, source_file_id uuid, raw_s3_path text, is_cycle boolean)
 LANGUAGE plpgsql
 STABLE
AS $function$
BEGIN
    IF p_output_link_id IS NULL THEN
        RAISE EXCEPTION 'dashboard_output_trace: output_link_id is required'
            USING ERRCODE = 'P0001',
                  HINT = 'Pass cp.output_link.output_link_id or a target row _ods_output_link_id.';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM cp.output_link ol WHERE ol.output_link_id = p_output_link_id) THEN
        RAISE EXCEPTION 'dashboard_output_trace: output_link_id % not found', p_output_link_id
            USING ERRCODE = 'P0001',
                  HINT = 'Query cp.output_link or inspect the target row _ods_output_link_id.';
    END IF;

    RETURN QUERY
    WITH RECURSIVE chain AS (
        SELECT p.lineage_link_id AS output_link_id,
               p.edge_type,
               p.consumer_run_id,
               p.upstream_run_id,
               p.source_file_id,
               1 AS hop
        FROM cp.v_provenance p
        WHERE p.lineage_link_id = p_output_link_id
      UNION ALL
        SELECT p.lineage_link_id AS output_link_id,
               p.edge_type,
               p.consumer_run_id,
               p.upstream_run_id,
               p.source_file_id,
               c.hop + 1
        FROM chain c
        JOIN cp.lineage_edge ce ON ce.lineage_link_id = c.output_link_id
        JOIN cp.v_provenance p ON p.lineage_link_id = ce.upstream_lineage_link_id
        WHERE ce.upstream_lineage_link_id IS NOT NULL
    ) CYCLE output_link_id SET is_cycle USING path
    SELECT DISTINCT
        c.hop,
        c.edge_type,
        c.output_link_id,
        c.consumer_run_id,
        r.pipeline_type,
        r.dataset,
        c.upstream_run_id,
        c.source_file_id,
        fc.s3_raw_path,
        c.is_cycle
    FROM chain c
    LEFT JOIN cp.run_log r ON r.run_id = c.consumer_run_id
    LEFT JOIN cp.file_catalogue fc ON fc.file_id = c.source_file_id
    ORDER BY c.hop, c.edge_type, c.consumer_run_id, c.source_file_id;
END $function$

CREATE OR REPLACE FUNCTION cp.dashboard_target_row_trace(p_target_schema text, p_target_table text, p_row_id bigint)
 RETURNS TABLE(hop integer, edge_type text, output_link_id uuid, consumer_run_id uuid, pipeline_type text, dataset text, upstream_run_id uuid, source_file_id uuid, raw_s3_path text, is_cycle boolean)
 LANGUAGE plpgsql
 STABLE
AS $function$
DECLARE
    v_regclass regclass;
    v_output_link_id uuid;
    v_missing text[];
BEGIN
    IF p_target_schema IS NULL OR p_target_table IS NULL OR p_row_id IS NULL THEN
        RAISE EXCEPTION 'dashboard_target_row_trace: schema, table, and row_id are required'
            USING ERRCODE = 'P0001',
                  HINT = 'Pass the target schema, table, and a row_id from that table.';
    END IF;

    v_regclass := to_regclass(format('%I.%I', p_target_schema, p_target_table));
    IF v_regclass IS NULL THEN
        RAISE EXCEPTION 'dashboard_target_row_trace: target table %.% does not exist',
                p_target_schema, p_target_table
            USING ERRCODE = 'P0001',
                  HINT = 'Query information_schema.tables for available target tables.';
    END IF;

    SELECT array_agg(col)
    INTO v_missing
    FROM unnest(ARRAY['row_id', '_ods_output_link_id']) AS required(col)
    WHERE NOT EXISTS (
        SELECT 1
        FROM information_schema.columns c
        WHERE c.table_schema = p_target_schema
          AND c.table_name = p_target_table
          AND c.column_name = required.col
    );

    IF coalesce(array_length(v_missing, 1), 0) > 0 THEN
        RAISE EXCEPTION 'dashboard_target_row_trace: target table %.% is missing required ODS columns: %',
                p_target_schema, p_target_table, array_to_string(v_missing, ', ')
            USING ERRCODE = 'P0001',
                  HINT = 'Expected row_id and _ods_output_link_id so the row can be traced to an output link.';
    END IF;

    EXECUTE format(
        'SELECT t._ods_output_link_id FROM %I.%I t WHERE t.row_id = $1',
        p_target_schema, p_target_table
    ) INTO v_output_link_id USING p_row_id;

    IF v_output_link_id IS NULL THEN
        RAISE EXCEPTION 'dashboard_target_row_trace: row % in %.% has no _ods_output_link_id',
                p_row_id, p_target_schema, p_target_table
            USING ERRCODE = 'P0001',
                  HINT = 'The row may not exist, or it was never stamped with an output link.';
    END IF;

    RETURN QUERY SELECT * FROM cp.dashboard_output_trace(v_output_link_id);
END $function$

CREATE OR REPLACE FUNCTION cp.dashboard_workflow_detail(p_workflow_run_id text)
 RETURNS jsonb
 LANGUAGE plpgsql
 STABLE
AS $function$
DECLARE
    v_detail jsonb;
BEGIN
    IF p_workflow_run_id IS NULL THEN
        RAISE EXCEPTION 'dashboard_workflow_detail: workflow_run_id is required'
            USING ERRCODE = 'P0001',
                  HINT = 'Pass a workflow_run_id from cp.run_log or cp.dashboard_workflows().';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM cp.run_log WHERE workflow_run_id = p_workflow_run_id) THEN
        RAISE EXCEPTION 'dashboard_workflow_detail: workflow_run_id % not found', p_workflow_run_id
            USING ERRCODE = 'P0001',
                  HINT = 'Query cp.dashboard_workflows() to list available workflows.';
    END IF;

    SELECT jsonb_build_object(
        'workflow', (
            SELECT to_jsonb(w)
            FROM cp.dashboard_workflows() w
            WHERE w.workflow_run_id = p_workflow_run_id
        ),
        'runs', coalesce((
            SELECT jsonb_agg(
                jsonb_build_object(
                    'run_id', r.run_id,
                    'workflow_run_id', r.workflow_run_id,
                    'trigger_type', r.trigger_type,
                    'replay_of_run_id', r.replay_of_run_id,
                    'pipeline_type', r.pipeline_type,
                    'domain', r.domain,
                    'dataset', r.dataset,
                    'business_date', r.business_date,
                    'file_id', r.file_id,
                    'status', r.status,
                    'record_count_in', r.record_count_in,
                    'record_count_out', r.record_count_out,
                    'error', r.error,
                    'started_at', r.started_at,
                    'finished_at', r.finished_at,
                    'orchestrator_type', r.orchestrator_type,
                    'orchestrator_dag_id', r.orchestrator_dag_id,
                    'orchestrator_run_id', r.orchestrator_run_id,
                    'orchestrator_task_id', r.orchestrator_task_id,
                    'orchestrator_try_number', r.orchestrator_try_number,
                    'orchestrator_map_index', r.orchestrator_map_index,
                    'orchestrator_url', r.orchestrator_url,
                    'orchestrator_payload', r.orchestrator_payload,
                    'stages', coalesce((
                        SELECT jsonb_agg(to_jsonb(s) ORDER BY s.started_at, s.stage_log_id)
                        FROM cp.run_stage_log s
                        WHERE s.run_id = r.run_id
                    ), '[]'::jsonb)
                )
                ORDER BY r.started_at, r.pipeline_type, r.dataset, r.run_id
            )
            FROM cp.run_log r
            WHERE r.workflow_run_id = p_workflow_run_id
        ), '[]'::jsonb),
        'output_links', coalesce((
            SELECT jsonb_agg(
                jsonb_build_object(
                    'output_link_id', ol.output_link_id,
                    'consumer_run_id', ol.consumer_run_id,
                    'workflow_run_id', r.workflow_run_id,
                    'edge_type', ol.edge_type,
                    'sink_type', ol.sink_type,
                    'target_ref', ol.target_ref,
                    'transform_version', ol.transform_version,
                    'record_count', ol.record_count,
                    'created_at', ol.created_at,
                    'input_edges', coalesce((
                        SELECT jsonb_agg(to_jsonb(ie) ORDER BY ie.input_slot, ie.input_edge_id)
                        FROM cp.input_edge ie
                        WHERE ie.output_link_id = ol.output_link_id
                    ), '[]'::jsonb)
                )
                ORDER BY r.started_at, ol.created_at, ol.output_link_id
            )
            FROM cp.run_log r
            JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
            WHERE r.workflow_run_id = p_workflow_run_id
        ), '[]'::jsonb),
        'target_visibility', coalesce((
            SELECT jsonb_agg(
                jsonb_build_object(
                    'visibility_id', tv.visibility_id,
                    'domain', tv.domain,
                    'dataset', tv.dataset,
                    'business_date', tv.business_date,
                    'sink_type', tv.sink_type,
                    'target_name', tv.target_name,
                    'file_id', tv.file_id,
                    'output_link_id', tv.lineage_link_id,
                    'producer_run_id', tv.producer_run_id,
                    'workflow_run_id', tv.workflow_run_id,
                    'replacement_scope', tv.replacement_scope,
                    'replacement_key', tv.replacement_key,
                    'status', tv.status,
                    'activated_at', tv.activated_at,
                    'deactivated_at', tv.deactivated_at,
                    'superseded_by', tv.superseded_by,
                    'reason', tv.reason,
                    'created_at', tv.created_at
                )
                ORDER BY tv.dataset, tv.business_date, tv.replacement_key, tv.activated_at
            )
            FROM ods.target_visibility tv
            WHERE tv.workflow_run_id = p_workflow_run_id
        ), '[]'::jsonb)
    )
    INTO v_detail;

    RETURN v_detail;
END $function$

CREATE OR REPLACE FUNCTION cp.dashboard_workflows()
 RETURNS TABLE(workflow_run_id text, business_date date, trigger_type text, domain text, run_count bigint, stage_count bigint, output_count bigint, input_count bigint, target_visibility_count bigint, succeeded_count bigint, failed_count bigint, running_count bigint, has_replay boolean, orchestrator_type text, orchestrator_dag_id text, orchestrator_run_id text, datasets text[], pipeline_types text[], first_started_at timestamp with time zone, last_finished_at timestamp with time zone)
 LANGUAGE sql
 STABLE
AS $function$
WITH run_rollup AS (
    SELECT
        workflow_run_id,
        min(business_date) AS business_date,
        min(trigger_type) AS trigger_type,
        min(domain) AS domain,
        count(*) AS run_count,
        count(*) FILTER (WHERE status = 'succeeded') AS succeeded_count,
        count(*) FILTER (WHERE status = 'failed') AS failed_count,
        count(*) FILTER (WHERE status = 'running') AS running_count,
        bool_or(replay_of_run_id IS NOT NULL) AS has_replay,
        max(orchestrator_type) FILTER (WHERE orchestrator_type IS NOT NULL) AS orchestrator_type,
        max(orchestrator_dag_id) FILTER (WHERE orchestrator_dag_id IS NOT NULL) AS orchestrator_dag_id,
        max(orchestrator_run_id) FILTER (WHERE orchestrator_run_id IS NOT NULL) AS orchestrator_run_id,
        array_agg(DISTINCT dataset ORDER BY dataset) AS datasets,
        array_agg(DISTINCT pipeline_type ORDER BY pipeline_type) AS pipeline_types,
        min(started_at) AS first_started_at,
        max(finished_at) AS last_finished_at
    FROM cp.run_log
    GROUP BY workflow_run_id
),
stage_rollup AS (
    SELECT r.workflow_run_id, count(*) AS stage_count
    FROM cp.run_log r
    JOIN cp.run_stage_log s ON s.run_id = r.run_id
    GROUP BY r.workflow_run_id
),
output_rollup AS (
    SELECT r.workflow_run_id, count(*) AS output_count
    FROM cp.run_log r
    JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    GROUP BY r.workflow_run_id
),
input_rollup AS (
    SELECT r.workflow_run_id, count(*) AS input_count
    FROM cp.run_log r
    JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    JOIN cp.input_edge ie ON ie.output_link_id = ol.output_link_id
    GROUP BY r.workflow_run_id
),
visibility_rollup AS (
    SELECT workflow_run_id, count(*) AS target_visibility_count
    FROM ods.target_visibility
    GROUP BY workflow_run_id
)
SELECT
    rr.workflow_run_id,
    rr.business_date,
    rr.trigger_type,
    rr.domain,
    rr.run_count,
    coalesce(sr.stage_count, 0),
    coalesce(oroll.output_count, 0),
    coalesce(ir.input_count, 0),
    coalesce(vr.target_visibility_count, 0),
    rr.succeeded_count,
    rr.failed_count,
    rr.running_count,
    rr.has_replay,
    rr.orchestrator_type,
    rr.orchestrator_dag_id,
    rr.orchestrator_run_id,
    rr.datasets,
    rr.pipeline_types,
    rr.first_started_at,
    rr.last_finished_at
FROM run_rollup rr
LEFT JOIN stage_rollup sr USING (workflow_run_id)
LEFT JOIN output_rollup oroll USING (workflow_run_id)
LEFT JOIN input_rollup ir USING (workflow_run_id)
LEFT JOIN visibility_rollup vr USING (workflow_run_id)
ORDER BY rr.first_started_at, rr.workflow_run_id;
$function$

CREATE OR REPLACE FUNCTION cp.developer_diagnostics(p_workflow_run_id text, p_target_table text DEFAULT NULL::text)
 RETURNS TABLE(check_name text, severity text, object_type text, object_id text, message text, details jsonb)
 LANGUAGE plpgsql
 STABLE
AS $function$
DECLARE
    v_schema text;
    v_table text;
    v_table_regclass regclass;
    v_required_columns text[] := ARRAY[
        'row_id',
        '_ods_workflow_run_id',
        '_ods_output_link_id',
        '_ods_lineage_link_id',
        'payload'
    ];
    v_missing_columns text[];
BEGIN
    IF p_workflow_run_id IS NULL THEN
        RAISE EXCEPTION 'developer_diagnostics: workflow_run_id is required'
            USING ERRCODE = 'P0001',
                  HINT = 'Pass a workflow_run_id from cp.run_log or cp.dashboard_workflows().';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM cp.run_log WHERE workflow_run_id = p_workflow_run_id) THEN
        RAISE EXCEPTION 'developer_diagnostics: workflow_run_id % not found', p_workflow_run_id
            USING ERRCODE = 'P0001',
                  HINT = 'Query cp.dashboard_workflows() to list available workflows.';
    END IF;

    -- ---- unfinished run (status running, or never reached a finished_at) -----
    RETURN QUERY
    SELECT
        'unfinished_run'::text,
        'error'::text,
        'run_log'::text,
        r.run_id::text,
        format('Run %s/%s is not terminal', r.pipeline_type, r.dataset)::text,
        jsonb_build_object(
            'status', r.status,
            'started_at', r.started_at,
            'finished_at', r.finished_at,
            'error', r.error
        )
    FROM cp.run_log r
    WHERE r.workflow_run_id = p_workflow_run_id
      AND (r.finished_at IS NULL OR r.status = 'running');

    -- ---- unfinished stage (027): a stage that never closed, on ANY run --------
    RETURN QUERY
    SELECT
        'unfinished_stage'::text,
        'error'::text,
        'run_stage_log'::text,
        s.stage_log_id::text,
        format('Stage %s on run %s/%s is not closed', s.stage, r.pipeline_type, r.dataset)::text,
        jsonb_build_object(
            'run_id', r.run_id,
            'run_status', r.status,
            'stage', s.stage,
            'stage_status', s.status,
            'stage_started_at', s.started_at,
            'stage_finished_at', s.finished_at
        )
    FROM cp.run_log r
    JOIN cp.run_stage_log s ON s.run_id = r.run_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND (s.finished_at IS NULL OR s.status = 'running');

    -- ---- succeeded run with an unfinished stage ------------------------------
    RETURN QUERY
    SELECT
        'stage_not_closed_on_succeeded_run'::text,
        'error'::text,
        'run_stage_log'::text,
        s.stage_log_id::text,
        format('Run %s/%s succeeded but stage %s is not closed', r.pipeline_type, r.dataset, s.stage)::text,
        jsonb_build_object(
            'run_id', r.run_id,
            'stage', s.stage,
            'run_status', r.status,
            'stage_status', s.status,
            'stage_started_at', s.started_at,
            'stage_finished_at', s.finished_at
        )
    FROM cp.run_log r
    JOIN cp.run_stage_log s ON s.run_id = r.run_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND r.status = 'succeeded'
      AND (s.finished_at IS NULL OR s.status <> 'succeeded');

    -- ---- run without any stages ----------------------------------------------
    RETURN QUERY
    SELECT
        'run_without_stages'::text,
        'warning'::text,
        'run_log'::text,
        r.run_id::text,
        format('Run %s/%s has no stage rows', r.pipeline_type, r.dataset)::text,
        jsonb_build_object('status', r.status, 'started_at', r.started_at, 'finished_at', r.finished_at)
    FROM cp.run_log r
    LEFT JOIN cp.run_stage_log s ON s.run_id = r.run_id
    WHERE r.workflow_run_id = p_workflow_run_id
    GROUP BY r.run_id, r.pipeline_type, r.dataset, r.status, r.started_at, r.finished_at
    HAVING count(s.run_id) = 0;

    -- ---- successful run without an output_link -------------------------------
    RETURN QUERY
    SELECT
        'succeeded_run_without_output_link'::text,
        'error'::text,
        'run_log'::text,
        r.run_id::text,
        format('Succeeded run %s/%s created no output_link', r.pipeline_type, r.dataset)::text,
        jsonb_build_object('status', r.status, 'record_count_out', r.record_count_out)
    FROM cp.run_log r
    LEFT JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND r.status = 'succeeded'
    GROUP BY r.run_id, r.pipeline_type, r.dataset, r.status, r.record_count_out
    HAVING count(ol.output_link_id) = 0;

    -- ---- output_link without any input_edge ----------------------------------
    RETURN QUERY
    SELECT
        'output_link_without_input_edge'::text,
        'error'::text,
        'output_link'::text,
        ol.output_link_id::text,
        format('Output link %s from %s/%s has no input_edge rows', ol.edge_type, r.pipeline_type, r.dataset)::text,
        jsonb_build_object('run_id', r.run_id, 'target_ref', ol.target_ref, 'record_count', ol.record_count)
    FROM cp.run_log r
    JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    LEFT JOIN cp.input_edge ie ON ie.output_link_id = ol.output_link_id
    WHERE r.workflow_run_id = p_workflow_run_id
    GROUP BY r.run_id, r.pipeline_type, r.dataset, ol.output_link_id, ol.edge_type, ol.target_ref, ol.record_count
    HAVING count(ie.input_edge_id) = 0;

    -- ---- input_edge missing input identity (non-annotation edge types) -------
    -- P1a FIX: the 012 edge_must_anchor CHECK legitimately exempts
    --   'quarantine','orchestrates','replay' from anchoring to a file/upstream
    --   output — they carry context in source_ref (e.g. a quarantine edge's
    --   source_ref.raw_file_id, a replay edge's dlq_id). Exempt the SAME set here
    --   so a sanctioned DLQ/replay lineage edge is NOT reported dirty. (Was: only
    --   'orchestrates' exempt, falsely flagging valid quarantine/replay edges.)
    RETURN QUERY
    SELECT
        'input_edge_without_input_identifier'::text,
        'error'::text,
        'input_edge'::text,
        ie.input_edge_id::text,
        'Input edge points to neither source_file_id nor upstream_output_link_id'::text,
        jsonb_build_object('output_link_id', ol.output_link_id, 'edge_type', ie.edge_type, 'source_ref', ie.source_ref)
    FROM cp.run_log r
    JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    JOIN cp.input_edge ie ON ie.output_link_id = ol.output_link_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND ie.edge_type NOT IN ('orchestrates','quarantine','replay')
      AND ie.source_file_id IS NULL
      AND ie.upstream_output_link_id IS NULL;

    -- ---- downstream (run-to-run) input edge missing upstream_output_link_id ---
    RETURN QUERY
    SELECT
        'downstream_edge_missing_upstream_output_link'::text,
        'error'::text,
        'input_edge'::text,
        ie.input_edge_id::text,
        'Downstream input names upstream_run_id but not the exact upstream_output_link_id'::text,
        jsonb_build_object(
            'output_link_id', ol.output_link_id,
            'upstream_run_id', ie.upstream_run_id,
            'edge_type', ie.edge_type
        )
    FROM cp.run_log r
    JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    JOIN cp.input_edge ie ON ie.output_link_id = ol.output_link_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND ie.source_file_id IS NULL
      AND ie.upstream_run_id IS NOT NULL
      AND ie.upstream_output_link_id IS NULL;

    -- ---- input_edge references an upstream output link that does not exist ----
    RETURN QUERY
    SELECT
        'input_edge_broken_upstream_output_link'::text,
        'error'::text,
        'input_edge'::text,
        ie.input_edge_id::text,
        'Input edge references an upstream_output_link_id that does not exist'::text,
        jsonb_build_object('output_link_id', ol.output_link_id, 'upstream_output_link_id', ie.upstream_output_link_id)
    FROM cp.run_log r
    JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    JOIN cp.input_edge ie ON ie.output_link_id = ol.output_link_id
    LEFT JOIN cp.output_link upstream ON upstream.output_link_id = ie.upstream_output_link_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND ie.upstream_output_link_id IS NOT NULL
      AND upstream.output_link_id IS NULL;

    -- ---- output_link target_ref missing required identity fields -------------
    RETURN QUERY
    SELECT
        'output_link_missing_target_ref_fields'::text,
        'error'::text,
        'output_link'::text,
        ol.output_link_id::text,
        'Output link target_ref must include path, content_hash, and version'::text,
        jsonb_build_object('edge_type', ol.edge_type, 'target_ref', ol.target_ref)
    FROM cp.run_log r
    JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND (
          ol.target_ref IS NULL
          OR NOT (ol.target_ref ? 'path')
          OR NOT (ol.target_ref ? 'content_hash')
          OR NOT (ol.target_ref ? 'version')
      );

    -- ---- visibility conflict: >1 active 'Y' per replacement key --------------
    -- F5 FIX: GROUP BY the FULL uq_target_visibility_active column set
    --   (adds sink_type + target_name). The unique index is on
    --   (domain,dataset,business_date,sink_type,target_name,replacement_scope,
    --    replacement_key) WHERE status='Y'; mirroring it here means only a TRUE
    --   >1-active-per-key is flagged. Previously the GROUP BY omitted
    --   sink_type/target_name, so two legitimately-distinct active rows that
    --   differed only by sink_type/target_name were FALSELY flagged.
    RETURN QUERY
    SELECT
        'active_visibility_conflict'::text,
        'error'::text,
        'target_visibility'::text,
        concat(tv.domain, '/', tv.dataset, '/', tv.business_date, '/',
               tv.sink_type, '/', tv.target_name, '/', tv.replacement_key)::text,
        'More than one active target visibility row exists for the same replacement key'::text,
        jsonb_build_object(
            'domain', tv.domain,
            'dataset', tv.dataset,
            'business_date', tv.business_date,
            'sink_type', tv.sink_type,
            'target_name', tv.target_name,
            'replacement_scope', tv.replacement_scope,
            'replacement_key', tv.replacement_key,
            'active_output_link_ids', array_agg(tv.lineage_link_id ORDER BY tv.activated_at)
        )
    FROM ods.target_visibility tv
    WHERE tv.status = 'Y'
      AND EXISTS (
          SELECT 1
          FROM cp.run_log r
          WHERE r.workflow_run_id = p_workflow_run_id
            AND r.domain = tv.domain
            AND r.dataset = tv.dataset
            AND r.business_date = tv.business_date
      )
    GROUP BY tv.domain, tv.dataset, tv.business_date, tv.sink_type, tv.target_name,
             tv.replacement_scope, tv.replacement_key
    HAVING count(*) > 1;

    -- ---- Airflow/orchestrator identity missing -------------------------------
    RETURN QUERY
    SELECT
        'airflow_identity_missing'::text,
        'error'::text,
        'run_log'::text,
        r.run_id::text,
        'Airflow-triggered run is missing one or more orchestrator identity columns'::text,
        jsonb_build_object(
            'pipeline_type', r.pipeline_type,
            'dataset', r.dataset,
            'trigger_type', r.trigger_type,
            'orchestrator_type', r.orchestrator_type,
            'orchestrator_dag_id', r.orchestrator_dag_id,
            'orchestrator_run_id', r.orchestrator_run_id,
            'orchestrator_task_id', r.orchestrator_task_id
        )
    FROM cp.run_log r
    WHERE r.workflow_run_id = p_workflow_run_id
      AND r.trigger_type = 'airflow'
      AND (
          r.orchestrator_type IS NULL
          OR r.orchestrator_dag_id IS NULL
          OR r.orchestrator_run_id IS NULL
          OR r.orchestrator_task_id IS NULL
      );

    -- ---- reconciliation missing or breached for a sink run -------------------
    RETURN QUERY
    SELECT
        'sink_reconciliation_missing_or_breached'::text,
        CASE WHEN rl.recon_id IS NULL THEN 'warning' ELSE 'error' END::text,
        'reconciliation_log'::text,
        coalesce(rl.recon_id::text, r.run_id::text),
        CASE
            WHEN rl.recon_id IS NULL THEN format('Sink run %s/%s has no reconciliation row', r.pipeline_type, r.dataset)
            ELSE format('Sink run %s/%s reconciliation status is %s', r.pipeline_type, r.dataset, rl.status)
        END::text,
        jsonb_build_object(
            'run_id', r.run_id,
            'check_type', rl.check_type,
            'source_count', rl.source_count,
            'accounted_count', rl.accounted_count,
            'discrepancy', rl.discrepancy,
            'status', rl.status,
            'metrics', rl.metrics
        )
    FROM cp.run_log r
    LEFT JOIN cp.reconciliation_log rl ON rl.run_id = r.run_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND r.pipeline_type = 'sink'
      AND (rl.recon_id IS NULL OR rl.status <> 'ok');

    -- ---- DLQ row missing trace context (027) ---------------------------------
    RETURN QUERY
    SELECT
        'dlq_row_missing_trace_context'::text,
        'error'::text,
        'dlq'::text,
        d.dlq_id::text,
        'DLQ row is missing trace context (quarantine output link or source identity)'::text,
        jsonb_build_object(
            'run_id', d.run_id,
            'stage', d.stage,
            'reason', d.reason,
            'status', d.status,
            'quarantine_output_link_id', d.quarantine_output_link_id,
            'source_ref', d.source_ref,
            'payload_ref', d.payload_ref
        )
    FROM cp.dlq d
    JOIN cp.run_log r ON r.run_id = d.run_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND (
          d.quarantine_output_link_id IS NULL
          OR (d.source_ref IS NULL AND d.payload_ref IS NULL)
      );

    -- ---- quarantine output_link with no corresponding cp.dlq rows (027) ------
    RETURN QUERY
    SELECT
        'quarantine_output_without_dlq_rows'::text,
        'error'::text,
        'output_link'::text,
        ol.output_link_id::text,
        'Quarantine output_link has no cp.dlq row referencing it'::text,
        jsonb_build_object('run_id', r.run_id, 'target_ref', ol.target_ref, 'record_count', ol.record_count)
    FROM cp.run_log r
    JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    LEFT JOIN cp.dlq d ON d.quarantine_output_link_id = ol.output_link_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND ol.edge_type = 'quarantine'
    GROUP BY r.run_id, ol.output_link_id, ol.target_ref, ol.record_count
    HAVING count(d.dlq_id) = 0;

    -- ---- schema-validation output missing schema_version (027) ---------------
    RETURN QUERY
    SELECT
        'schema_validation_output_missing_schema_version'::text,
        'error'::text,
        'output_link'::text,
        ol.output_link_id::text,
        'Canonical output target_ref is missing schema_version but a schema_contract exists and a sibling canonical output records one'::text,
        jsonb_build_object(
            'run_id', r.run_id,
            'domain', r.domain,
            'dataset', r.dataset,
            'edge_type', ol.edge_type,
            'target_ref', ol.target_ref
        )
    FROM cp.run_log r
    JOIN cp.output_link ol ON ol.consumer_run_id = r.run_id
    WHERE r.workflow_run_id = p_workflow_run_id
      AND ol.edge_type = 'curated_to_canonical'
      AND NOT (ol.target_ref ? 'schema_version')
      AND EXISTS (
          SELECT 1 FROM cp.schema_contract sc
          WHERE sc.domain = r.domain
            AND sc.dataset = r.dataset
      )
      AND EXISTS (
          SELECT 1
          FROM cp.run_log r2
          JOIN cp.output_link ol2 ON ol2.consumer_run_id = r2.run_id
          WHERE r2.workflow_run_id = p_workflow_run_id
            AND ol2.edge_type = 'curated_to_canonical'
            AND (ol2.target_ref ? 'schema_version')
      );

    -- ====================== target-row checks (scoped to a table) =============
    IF p_target_table IS NOT NULL THEN
        IF length(trim(p_target_table)) = 0 THEN
            RAISE EXCEPTION 'developer_diagnostics: target table cannot be blank'
                USING ERRCODE = 'P0001',
                      HINT = 'Use a table name such as policy_claim or ods.policy_claim, or pass NULL to skip target-row checks.';
        END IF;

        IF array_length(string_to_array(p_target_table, '.'), 1) > 2 THEN
            RAISE EXCEPTION 'developer_diagnostics: target table % is not valid', p_target_table
                USING ERRCODE = 'P0001',
                      HINT = 'Use table or schema.table form, for example ods.policy_claim.';
        END IF;

        IF position('.' IN p_target_table) > 0 THEN
            v_schema := split_part(p_target_table, '.', 1);
            v_table := split_part(p_target_table, '.', 2);
        ELSE
            v_schema := 'ods';
            v_table := p_target_table;
        END IF;

        SELECT to_regclass(format('%I.%I', v_schema, v_table)) INTO v_table_regclass;
        IF v_table_regclass IS NULL THEN
            RAISE EXCEPTION 'developer_diagnostics: target table %.% does not exist', v_schema, v_table
                USING ERRCODE = 'P0001',
                      HINT = 'Query information_schema.tables for available target tables, or pass NULL to skip target-row checks.';
        END IF;

        SELECT array_agg(required_col)
        INTO v_missing_columns
        FROM unnest(v_required_columns) AS required_col
        WHERE NOT EXISTS (
            SELECT 1
            FROM information_schema.columns c
            WHERE c.table_schema = v_schema
              AND c.table_name = v_table
              AND c.column_name = required_col
        );

        IF v_missing_columns IS NOT NULL THEN
            RAISE EXCEPTION 'developer_diagnostics: target table %.% is missing required ODS columns: %',
                    v_schema, v_table, array_to_string(v_missing_columns, ', ')
                USING ERRCODE = 'P0001',
                      HINT = 'Expected row_id, _ods_workflow_run_id, _ods_output_link_id, _ods_lineage_link_id, and payload.';
        END IF;

        -- target row missing ODS ids
        -- P2a FIX: attribute a row to THIS workflow either by its own
        --   _ods_workflow_run_id = $1 OR by its output link belonging to a run
        --   whose workflow_run_id = $1 (so a row that LOST _ods_workflow_run_id
        --   but still names a valid link of this workflow is detected). Flag the
        --   row when ANY required ODS stamp (_ods_workflow_run_id /
        --   _ods_output_link_id / _ods_lineage_link_id) is null. The contradictory
        --   `_ods_workflow_run_id = $1 AND _ods_workflow_run_id IS NULL` predicate
        --   that made the null-workflow case invisible is gone.
        RETURN QUERY EXECUTE format($fmt$
            SELECT
                'target_row_missing_ods_ids'::text,
                'error'::text,
                %L::text,
                t.row_id::text,
                'Target row is missing one or more required ODS stamp columns'::text,
                jsonb_build_object(
                    'row_id', t.row_id,
                    '_ods_workflow_run_id', t._ods_workflow_run_id,
                    '_ods_output_link_id', t._ods_output_link_id,
                    '_ods_lineage_link_id', t._ods_lineage_link_id,
                    'payload', t.payload
                )
            FROM %I.%I t
            LEFT JOIN cp.output_link ol ON ol.output_link_id = t._ods_output_link_id
            LEFT JOIN cp.run_log r      ON r.run_id = ol.consumer_run_id
            WHERE (
                      t._ods_workflow_run_id = $1
                      OR r.workflow_run_id = $1
                  )
              AND (
                      t._ods_workflow_run_id IS NULL
                      OR t._ods_output_link_id IS NULL
                      OR t._ods_lineage_link_id IS NULL
                  )
        $fmt$, format('%I.%I', v_schema, v_table), v_schema, v_table)
        USING p_workflow_run_id;

        -- target row that is a TOTAL ORPHAN: ALL three ODS ids are null, so it is
        -- unattributable to ANY workflow and the $1-scoped checks above can never
        -- see it. P2a FIX: detect it TABLE-WIDE (not $1-scoped) so it is never
        -- silently invisible. severity 'error'; object_type is the target table.
        RETURN QUERY EXECUTE format($fmt$
            SELECT
                'target_row_orphan_no_ods_ids'::text,
                'error'::text,
                %L::text,
                t.row_id::text,
                'Target row has NO ODS stamp columns at all (total orphan, unattributable to any workflow)'::text,
                jsonb_build_object(
                    'row_id', t.row_id,
                    '_ods_workflow_run_id', t._ods_workflow_run_id,
                    '_ods_output_link_id', t._ods_output_link_id,
                    '_ods_lineage_link_id', t._ods_lineage_link_id,
                    'payload', t.payload
                )
            FROM %I.%I t
            WHERE t._ods_workflow_run_id IS NULL
              AND t._ods_output_link_id IS NULL
              AND t._ods_lineage_link_id IS NULL
        $fmt$, format('%I.%I', v_schema, v_table), v_schema, v_table);

        -- target row whose output link does not exist
        -- P2a: also attributable by link->run workflow (a row with NULL
        --   _ods_workflow_run_id but a non-existent link is still this workflow's
        --   concern only when stamped with $1; a broken link cannot be joined to a
        --   run, so we keep the $1 self-stamp scope here — a null-workflow + broken
        --   link row is caught by target_row_missing_ods_ids / orphan above).
        RETURN QUERY EXECUTE format($fmt$
            SELECT
                'target_row_broken_output_link'::text,
                'error'::text,
                %L::text,
                t.row_id::text,
                'Target row references an _ods_output_link_id that does not exist in cp.output_link'::text,
                jsonb_build_object(
                    'row_id', t.row_id,
                    '_ods_workflow_run_id', t._ods_workflow_run_id,
                    '_ods_output_link_id', t._ods_output_link_id,
                    'payload', t.payload
                )
            FROM %I.%I t
            LEFT JOIN cp.output_link ol ON ol.output_link_id = t._ods_output_link_id
            WHERE t._ods_workflow_run_id = $1
              AND t._ods_output_link_id IS NOT NULL
              AND ol.output_link_id IS NULL
        $fmt$, format('%I.%I', v_schema, v_table), v_schema, v_table)
        USING p_workflow_run_id;

        -- target row workflow mismatch (unchanged): the row names a workflow id
        -- that disagrees with the workflow that produced its output link.
        RETURN QUERY EXECUTE format($fmt$
            SELECT
                'target_row_workflow_mismatch'::text,
                'error'::text,
                %L::text,
                t.row_id::text,
                'Target row workflow id disagrees with the workflow that produced its output link'::text,
                jsonb_build_object(
                    'row_id', t.row_id,
                    'target_workflow_run_id', t._ods_workflow_run_id,
                    'output_link_workflow_run_id', r.workflow_run_id,
                    '_ods_output_link_id', t._ods_output_link_id,
                    'producer_run_id', r.run_id,
                    'producer_pipeline_type', r.pipeline_type,
                    'producer_dataset', r.dataset,
                    'payload', t.payload
                )
            FROM %I.%I t
            JOIN cp.output_link ol ON ol.output_link_id = t._ods_output_link_id
            JOIN cp.run_log r ON r.run_id = ol.consumer_run_id
            WHERE t._ods_workflow_run_id = $1
              AND t._ods_workflow_run_id <> r.workflow_run_id
        $fmt$, format('%I.%I', v_schema, v_table), v_schema, v_table)
        USING p_workflow_run_id;
    END IF;
END $function$

CREATE OR REPLACE FUNCTION cp.finish_stage(p_stage_log_id bigint, p_status text, p_in bigint, p_out bigint, p_metrics jsonb)
 RETURNS void
 LANGUAGE plpgsql
AS $function$
BEGIN
    UPDATE cp.run_stage_log SET
        status = p_status, record_count_in = p_in, record_count_out = p_out,
        metrics = p_metrics, finished_at = clock_timestamp()
    WHERE stage_log_id = p_stage_log_id;
END $function$

CREATE OR REPLACE FUNCTION cp.get_schema_contract(p_domain text, p_dataset text, p_layer text, p_schema_version text DEFAULT NULL::text)
 RETURNS cp.schema_contract
 LANGUAGE sql
 STABLE
AS $function$
    SELECT *
    FROM cp.schema_contract
    WHERE domain = p_domain
      AND dataset = p_dataset
      AND layer = p_layer
      AND (p_schema_version IS NULL OR schema_version = p_schema_version)
      -- #1: on the LATEST path (p_schema_version IS NULL) exclude FUTURE-dated
      -- contracts (not yet in force). The exact-version path is exempt: it must
      -- return the requested version regardless of its effective date.
      AND (p_schema_version IS NOT NULL
           OR effective_from IS NULL
           OR effective_from <= current_date)
    -- #2: "latest" = highest NUMERIC version vector (correct semver), then the
    -- most-recently-effective, then the most-recently-registered as the final
    -- deterministic tiebreak. The version vector: every run of non-digits -> '.',
    -- trim '.', empty -> '0', split, cast to int[] (element-wise compared).
    ORDER BY
        string_to_array(
            coalesce(nullif(btrim(regexp_replace(schema_version, '\D+', '.', 'g'), '.'), ''), '0'),
            '.'
        )::int[] DESC,
        effective_from DESC NULLS LAST,
        created_at DESC
    LIMIT 1;
$function$

CREATE OR REPLACE FUNCTION cp.infer_artifact_format(p_uri text, p_explicit text DEFAULT NULL::text)
 RETURNS text
 LANGUAGE plpgsql
 IMMUTABLE
AS $function$
DECLARE
    v_uri TEXT := lower(COALESCE(p_uri, ''));
BEGIN
    IF p_explicit IS NOT NULL THEN
        RETURN p_explicit;
    END IF;
    IF v_uri LIKE 'postgres://%' THEN
        RETURN 'postgres';
    END IF;
    IF v_uri LIKE '%.zip' THEN
        RETURN 'zip';
    END IF;
    IF v_uri LIKE '%.json' THEN
        RETURN 'json';
    END IF;
    IF v_uri LIKE '%.yaml' OR v_uri LIKE '%.yml' THEN
        RETURN 'yaml';
    END IF;
    IF v_uri LIKE '%.html' THEN
        RETURN 'html';
    END IF;
    IF v_uri LIKE '%.csv' THEN
        RETURN 'csv';
    END IF;
    IF v_uri LIKE '%.parquet' THEN
        RETURN 'parquet';
    END IF;
    RETURN NULL;
END $function$

CREATE OR REPLACE FUNCTION cp.infer_artifact_type(p_uri text, p_explicit text DEFAULT NULL::text)
 RETURNS text
 LANGUAGE plpgsql
 IMMUTABLE
AS $function$
DECLARE
    v_uri TEXT := lower(COALESCE(p_uri, ''));
BEGIN
    IF p_explicit IS NOT NULL THEN
        RETURN p_explicit;
    END IF;
    IF v_uri LIKE 'postgres://%' THEN
        RETURN 'postgres_table';
    END IF;
    IF v_uri LIKE 'package://%' THEN
        RETURN 'workflow_package';
    END IF;
    IF v_uri LIKE 'evidence://%' THEN
        RETURN 'evidence_bundle';
    END IF;
    IF v_uri LIKE 'report://%' THEN
        RETURN 'report';
    END IF;
    IF v_uri LIKE 's3://silver/%' OR position('/silver/' IN v_uri) > 0 THEN
        RETURN 'silver_file';
    END IF;
    IF v_uri LIKE 's3://raw/%' OR position('/raw/' IN v_uri) > 0 THEN
        RETURN 'raw_file';
    END IF;
    IF v_uri LIKE '%.json' AND (position('/dlq/' IN v_uri) > 0 OR position('dlq' IN v_uri) > 0) THEN
        RETURN 'dlq_payload';
    END IF;
    RETURN 'other';
END $function$

CREATE OR REPLACE FUNCTION cp.latest_succeeded_run(p_domain text, p_dataset text, p_business_date date, p_pipeline_type text)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE v_run uuid;
BEGIN
    SELECT run_id INTO v_run FROM cp.run_log
    WHERE domain = p_domain AND dataset = p_dataset
      AND business_date = p_business_date AND pipeline_type = p_pipeline_type
      AND status = 'succeeded'
    ORDER BY finished_at DESC NULLS LAST, seq DESC
    LIMIT 1;
    RETURN v_run;
END $function$

CREATE OR REPLACE FUNCTION cp.patch_run(p_run_id uuid, p_patch jsonb)
 RETURNS void
 LANGUAGE plpgsql
AS $function$
BEGIN
    UPDATE cp.run_log SET
        status           = coalesce(p_patch->>'status', status),
        record_count_in  = coalesce((p_patch->>'record_count_in')::bigint, record_count_in),
        record_count_out = coalesce((p_patch->>'record_count_out')::bigint, record_count_out),
        error            = CASE WHEN p_patch ? 'error' THEN p_patch->>'error' ELSE error END,
        finished_at      = CASE WHEN p_patch->>'status' IN ('succeeded','failed')
                                THEN clock_timestamp() ELSE finished_at END
    WHERE run_id = p_run_id;
END $function$

CREATE OR REPLACE FUNCTION cp.quarantine(p_run_id uuid, p_stage text, p_reason text, p_source_ref jsonb, p_payload_ref text, p_record_count bigint, p_failed_payload jsonb DEFAULT NULL::jsonb, p_source_file_id uuid DEFAULT NULL::uuid)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE v_dlq uuid; v_link uuid;
BEGIN
    INSERT INTO cp.dlq (run_id, stage, reason, source_ref, payload_ref,
                        record_count, failed_payload, status)
    VALUES (p_run_id, p_stage, p_reason, p_source_ref, p_payload_ref,
            p_record_count, p_failed_payload, 'open')
    RETURNING dlq_id INTO v_dlq;
    -- First-class quarantine output_link. content_hash discriminated by dlq_id so
    -- two quarantine events in one run with the same payload_ref do not collapse
    -- via ON CONFLICT. path falls back to 'dlq:'||dlq_id so target_ref_contract
    -- (non-empty path + content_hash + non-empty version) holds. Capture the
    -- returned link id and stamp it on the dlq row (spec quarantine_output_link_id).
    --
    -- F2: ALSO stamp the edge's source_file_id with p_source_file_id (when given)
    -- so the quarantine output traces to the raw file via cp.v_provenance /
    -- trace_row.sql / dashboard_output_trace. write_lineage_link reads
    -- source_file_id from each edge object (nullif(elem->>'source_file_id','')),
    -- so a NULL p_source_file_id is stored as NULL (identical to the pre-030
    -- behaviour) and the 012 edge_must_anchor exemption still holds. source_ref is
    -- preserved exactly as before (the raw id remains in the JSON too).
    v_link := cp.write_lineage_link(
        p_run_id, 'quarantine',
        jsonb_build_object(
            'path', coalesce(nullif(p_payload_ref, ''), 'dlq:' || v_dlq::text),
            'content_hash', v_dlq::text,
            'dlq_id', v_dlq,
            'version', 1),
        p_record_count,
        jsonb_build_array(jsonb_build_object(
            'source_ref', p_source_ref,
            'source_file_id', p_source_file_id,
            'edge_type', 'quarantine',
            'record_count', p_record_count)));
    UPDATE cp.dlq SET quarantine_output_link_id = v_link WHERE dlq_id = v_dlq;
    RETURN v_dlq;
END $function$

CREATE OR REPLACE FUNCTION cp.reconcile_sink(p_run_id uuid, p_source_count bigint)
 RETURNS void
 LANGUAGE plpgsql
AS $function$
DECLARE v_dataset text; v_accounted bigint; v_disc bigint; v_status text;
BEGIN
    SELECT dataset INTO v_dataset FROM cp.run_log WHERE run_id = p_run_id;
    IF v_dataset IS NULL THEN
        RAISE EXCEPTION 'reconcile_sink: no run_log row for run %', p_run_id;
    END IF;
    IF to_regclass('ods.' || quote_ident(v_dataset)) IS NULL THEN
        RAISE EXCEPTION 'reconcile_sink: target table ods.% does not exist', v_dataset;
    END IF;

    -- GROUND TRUTH: count actual target rows whose lineage link is a
    -- canonical_to_sink link of THIS run. This is independent of any
    -- caller-supplied accounted number — it comes from the committed DB state.
    EXECUTE format(
        'SELECT count(*) FROM ods.%I r '
        'JOIN cp.lineage_link l ON l.lineage_link_id = r._ods_lineage_link_id '
        'WHERE l.consumer_run_id = $1 AND l.edge_type = ''canonical_to_sink''',
        v_dataset)
      INTO v_accounted USING p_run_id;

    v_disc := p_source_count - v_accounted;
    v_status := CASE WHEN v_disc = 0 THEN 'ok'
                     WHEN v_disc > 0 THEN 'breach'
                     ELSE 'double_count' END;

    INSERT INTO cp.reconciliation_log (run_id, check_type, source_count,
                                       accounted_count, discrepancy, status, metrics)
    VALUES (p_run_id, 'sink_graph', p_source_count, v_accounted, v_disc, v_status,
            jsonb_build_object('derived_accounted', v_accounted,
                               'graph_derived', true));
END $function$

CREATE OR REPLACE FUNCTION cp.reconcile_sink_link(p_lineage_link_id uuid, p_source_count bigint)
 RETURNS void
 LANGUAGE plpgsql
AS $function$
DECLARE v_run uuid; v_dataset text; v_accounted bigint; v_disc bigint; v_status text;
BEGIN
    SELECT l.consumer_run_id, r.dataset INTO v_run, v_dataset
      FROM cp.lineage_link l JOIN cp.run_log r ON r.run_id = l.consumer_run_id
     WHERE l.lineage_link_id = p_lineage_link_id;
    IF v_run IS NULL THEN
        RAISE EXCEPTION 'reconcile_sink_link: no lineage_link/run for link %', p_lineage_link_id;
    END IF;
    IF to_regclass('ods.' || quote_ident(v_dataset)) IS NULL THEN
        RAISE EXCEPTION 'reconcile_sink_link: target table ods.% does not exist', v_dataset;
    END IF;

    -- GROUND TRUTH for THIS output: count rows stamped with this link only.
    EXECUTE format(
        'SELECT count(*) FROM ods.%I WHERE _ods_lineage_link_id = $1',
        v_dataset)
      INTO v_accounted USING p_lineage_link_id;

    v_disc := p_source_count - v_accounted;
    v_status := CASE WHEN v_disc = 0 THEN 'ok'
                     WHEN v_disc > 0 THEN 'breach'
                     ELSE 'double_count' END;

    INSERT INTO cp.reconciliation_log (run_id, check_type, source_count,
                                       accounted_count, discrepancy, status, metrics)
    VALUES (v_run, 'sink_link', p_source_count, v_accounted, v_disc, v_status,
            jsonb_build_object('derived_accounted', v_accounted,
                               'lineage_link_id', p_lineage_link_id::text,
                               'graph_derived', true));
END $function$

CREATE OR REPLACE FUNCTION cp.reconcile_workflow(p_workflow_run_id text, p_source_datasets text[] DEFAULT NULL::text[], p_leaf_target text DEFAULT NULL::text)
 RETURNS void
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_raw_in bigint; v_sink_out bigint := 0; v_dlq_out bigint;
    v_accounted bigint; v_disc bigint; v_status text;
    v_terminal_run uuid; v_ds text; v_cnt bigint;
BEGIN
    -- (a) deterministic terminal run: finished_at DESC NULLS LAST, seq DESC
    --     (matches 028 discovery tiebreak; kept from FIX-A / 030).
    SELECT run_id INTO v_terminal_run FROM cp.run_log
     WHERE workflow_run_id = p_workflow_run_id
     ORDER BY finished_at DESC NULLS LAST, seq DESC LIMIT 1;
    IF v_terminal_run IS NULL THEN
        RAISE EXCEPTION 'reconcile_workflow: no runs for workflow %', p_workflow_run_id;
    END IF;

    -- raw_in: rows that ENTERED on the FACT SPINE — the raw_to_curated link
    -- counts for this workflow, RESTRICTED to the fact dataset(s) when
    -- p_source_datasets is given (so the customer/policy DIMENSION is OFF-spine
    -- and excluded). When NULL: ALL raw_to_curated (single-source fallback).
    SELECT coalesce(sum(l.record_count), 0) INTO v_raw_in
      FROM cp.lineage_link l JOIN cp.run_log r ON r.run_id = l.consumer_run_id
     WHERE r.workflow_run_id = p_workflow_run_id
       AND l.edge_type = 'raw_to_curated'
       AND (p_source_datasets IS NULL OR r.dataset = ANY(p_source_datasets));

    -- sink_out: actual LEAF-detail sink rows. ONLY canonical_to_sink — NEVER
    -- detail_to_aggregate (the aggregate is OFF-spine; verified per-hop by
    -- reconcile_sink_link). (c) reverts the unsound 030 change.
    --
    -- When p_leaf_target is given, count rows of ONLY ods.<p_leaf_target> whose
    -- canonical_to_sink link's producing run.dataset = p_leaf_target (the SPECIFIC
    -- leaf detail), which EXCLUDES the daily aggregate dataset (it also carries a
    -- canonical_to_sink sink link). When NULL, iterate every distinct dataset that
    -- has a canonical_to_sink link (single-source fallback). Same dynamic %I +
    -- to_regclass guard pattern as the 015/030 body.
    FOR v_ds IN
        SELECT DISTINCT r.dataset
          FROM cp.lineage_link l JOIN cp.run_log r ON r.run_id = l.consumer_run_id
         WHERE r.workflow_run_id = p_workflow_run_id
           AND l.edge_type = 'canonical_to_sink'
           AND (p_leaf_target IS NULL OR r.dataset = p_leaf_target)
    LOOP
        IF to_regclass('ods.' || quote_ident(v_ds)) IS NULL THEN
            RAISE EXCEPTION 'reconcile_workflow: target table ods.% does not exist', v_ds;
        END IF;
        EXECUTE format(
            'SELECT count(*) FROM ods.%I t '
            'JOIN cp.lineage_link l ON l.lineage_link_id = t._ods_lineage_link_id '
            'JOIN cp.run_log r ON r.run_id = l.consumer_run_id '
            'WHERE r.workflow_run_id = $1 '
            '  AND l.edge_type = ''canonical_to_sink'' '
            '  AND ($2 IS NULL OR r.dataset = $2)',
            v_ds)
          INTO v_cnt USING p_workflow_run_id, p_leaf_target;
        v_sink_out := v_sink_out + v_cnt;
    END LOOP;

    -- dlq_out: rows quarantined that STILL represent un-recovered loss.
    -- (b) exclude DLQ rows that were resolved/replayed — that loss has been
    --     recovered (a replay run re-emitted it) so counting it again would
    --     double-count it against raw_in. Kept from FIX-A / 030.
    SELECT coalesce(sum(d.record_count), 0) INTO v_dlq_out
      FROM cp.dlq d JOIN cp.run_log r ON r.run_id = d.run_id
     WHERE r.workflow_run_id = p_workflow_run_id
       AND d.status NOT IN ('resolved','replayed');

    -- #4: reject a VACUOUS reconcile. raw_in=0 AND sink_out=0 AND dlq_out=0 means
    -- nothing was selected on either side (a typo'd/empty p_source_datasets, or a
    -- p_leaf_target that matches no rows): 0 == 0 + 0 would otherwise report a
    -- false 'ok'. A genuine workflow always has >=1 fact row, so an all-zero
    -- reconcile is a CONFIGURATION error, not a clean balance.
    IF v_raw_in = 0 AND v_sink_out = 0 AND v_dlq_out = 0 THEN
        RAISE EXCEPTION 'reconcile_workflow: nothing to reconcile for workflow % (raw_in=0, sink_out=0) — check p_source_datasets/p_leaf_target', p_workflow_run_id
            USING ERRCODE = 'P0001';
    END IF;

    v_accounted := v_sink_out + v_dlq_out;
    v_disc := v_raw_in - v_accounted;
    v_status := CASE WHEN v_disc = 0 THEN 'ok'
                     WHEN v_disc > 0 THEN 'breach'
                     ELSE 'double_count' END;

    INSERT INTO cp.reconciliation_log (run_id, check_type, source_count,
                                       accounted_count, discrepancy, status, metrics)
    VALUES (v_terminal_run, 'workflow', v_raw_in, v_accounted, v_disc, v_status,
            jsonb_build_object('raw_in', v_raw_in, 'sink_out', v_sink_out,
                               'dlq_out', v_dlq_out,
                               'workflow_run_id', p_workflow_run_id,
                               'source_datasets', to_jsonb(p_source_datasets),
                               'leaf_target', p_leaf_target,
                               'aggregates_excluded', true,
                               'graph_derived', true));
END $function$

CREATE OR REPLACE FUNCTION cp.register_artifact(p_artifact_type text, p_artifact_role text, p_domain text, p_dataset text, p_business_date date, p_uri text, p_content_hash text, p_format text, p_storage_state text, p_workflow_run_id text, p_producer_run_id uuid, p_output_link_id uuid, p_source_file_id uuid, p_workflow_package_version_id uuid, p_metadata jsonb DEFAULT '{}'::jsonb)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_artifact_id UUID;
BEGIN
    IF p_uri IS NULL OR p_uri = '' THEN
        RAISE EXCEPTION 'artifact uri is required';
    END IF;
    IF p_content_hash IS NULL OR p_content_hash = '' THEN
        RAISE EXCEPTION 'artifact content_hash is required';
    END IF;

    INSERT INTO cp.artifact_catalogue (
        artifact_type,
        artifact_role,
        domain,
        dataset,
        business_date,
        uri,
        content_hash,
        format,
        storage_state,
        workflow_run_id,
        producer_run_id,
        output_link_id,
        source_file_id,
        workflow_package_version_id,
        metadata
    )
    VALUES (
        cp.infer_artifact_type(p_uri, p_artifact_type),
        p_artifact_role,
        p_domain,
        p_dataset,
        p_business_date,
        p_uri,
        p_content_hash,
        cp.infer_artifact_format(p_uri, p_format),
        COALESCE(p_storage_state, 'active'),
        p_workflow_run_id,
        p_producer_run_id,
        p_output_link_id,
        p_source_file_id,
        p_workflow_package_version_id,
        COALESCE(p_metadata, '{}'::jsonb)
    )
    ON CONFLICT (artifact_type, uri, content_hash)
    DO UPDATE SET
        artifact_role = COALESCE(EXCLUDED.artifact_role, cp.artifact_catalogue.artifact_role),
        domain = COALESCE(EXCLUDED.domain, cp.artifact_catalogue.domain),
        dataset = COALESCE(EXCLUDED.dataset, cp.artifact_catalogue.dataset),
        business_date = COALESCE(EXCLUDED.business_date, cp.artifact_catalogue.business_date),
        format = COALESCE(EXCLUDED.format, cp.artifact_catalogue.format),
        storage_state = EXCLUDED.storage_state,
        workflow_run_id = COALESCE(EXCLUDED.workflow_run_id, cp.artifact_catalogue.workflow_run_id),
        producer_run_id = COALESCE(EXCLUDED.producer_run_id, cp.artifact_catalogue.producer_run_id),
        output_link_id = COALESCE(EXCLUDED.output_link_id, cp.artifact_catalogue.output_link_id),
        source_file_id = COALESCE(EXCLUDED.source_file_id, cp.artifact_catalogue.source_file_id),
        workflow_package_version_id = COALESCE(
            EXCLUDED.workflow_package_version_id,
            cp.artifact_catalogue.workflow_package_version_id
        ),
        metadata = cp.artifact_catalogue.metadata || EXCLUDED.metadata,
        updated_at = now()
    RETURNING artifact_id INTO v_artifact_id;

    RETURN v_artifact_id;
END $function$

CREATE OR REPLACE FUNCTION cp.register_file(p_s3_raw_path text, p_file_md5 text, p_business_date date, p_domain text, p_dataset text)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE v_file uuid;
BEGIN
    INSERT INTO cp.file_catalogue (s3_raw_path, file_md5, business_date, domain, dataset)
    VALUES (p_s3_raw_path, p_file_md5, p_business_date, p_domain, p_dataset)
    ON CONFLICT (file_md5, business_date, domain, dataset)
        DO UPDATE SET state = cp.file_catalogue.state  -- no-op so RETURNING fires
    RETURNING file_id INTO v_file;
    RETURN v_file;
END $function$

CREATE OR REPLACE FUNCTION cp.register_output_artifact(p_output_link_id uuid, p_artifact_type text, p_edge_type text, p_target_ref jsonb, p_record_count integer, p_sink_type text DEFAULT NULL::text, p_transform_version text DEFAULT NULL::text, p_metadata jsonb DEFAULT '{}'::jsonb)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_run RECORD;
BEGIN
    SELECT r.workflow_run_id,
           r.run_id,
           r.domain,
           r.dataset,
           r.business_date,
           r.workflow_package_version_id
    INTO v_run
    FROM cp.lineage_link l
    JOIN cp.run_log r ON r.run_id = l.consumer_run_id
    WHERE l.lineage_link_id = p_output_link_id;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'output link not found for artefact catalogue: %', p_output_link_id;
    END IF;
    IF p_target_ref IS NULL OR p_target_ref->>'path' IS NULL OR p_target_ref->>'content_hash' IS NULL THEN
        RAISE EXCEPTION 'target_ref path/content_hash are required for output artefact';
    END IF;

    RETURN cp.register_artifact(
        COALESCE(p_artifact_type, CASE WHEN p_sink_type = 'postgres' THEN 'postgres_table' ELSE NULL END),
        'lineage_output',
        v_run.domain,
        v_run.dataset,
        v_run.business_date,
        p_target_ref->>'path',
        p_target_ref->>'content_hash',
        NULL,
        'active',
        v_run.workflow_run_id,
        v_run.run_id,
        p_output_link_id,
        NULL,
        v_run.workflow_package_version_id,
        jsonb_build_object(
            'edge_type', p_edge_type,
            'sink_type', p_sink_type,
            'target_ref', p_target_ref,
            'record_count', p_record_count,
            'transform_version', p_transform_version
        ) || COALESCE(p_metadata, '{}'::jsonb)
    );
END $function$

CREATE OR REPLACE FUNCTION cp.register_workflow_package_artifact(p_workflow_package_version_id uuid, p_metadata jsonb DEFAULT '{}'::jsonb)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_pkg RECORD;
BEGIN
    SELECT wp.package_name,
           wp.domain,
           wpv.version,
           wpv.package_hash,
           wpv.ol_hash,
           wpv.status
    INTO v_pkg
    FROM cp.workflow_package_version wpv
    JOIN cp.workflow_package wp
      ON wp.workflow_package_id = wpv.workflow_package_id
    WHERE wpv.workflow_package_version_id = p_workflow_package_version_id;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'workflow package version not found for artefact catalogue: %',
            p_workflow_package_version_id;
    END IF;

    RETURN cp.register_artifact(
        'workflow_package',
        'canonical_package',
        v_pkg.domain,
        NULL,
        NULL,
        'package://' || v_pkg.package_name || '/' || v_pkg.version,
        v_pkg.package_hash,
        'json',
        'active',
        NULL,
        NULL,
        NULL,
        NULL,
        p_workflow_package_version_id,
        jsonb_build_object('ol_hash', v_pkg.ol_hash, 'status', v_pkg.status)
            || COALESCE(p_metadata, '{}'::jsonb)
    );
END $function$

CREATE OR REPLACE FUNCTION cp.resolve_dlq(p_dlq_id uuid, p_status text, p_resolved_by_run_id uuid DEFAULT NULL::uuid, p_resolved_by_output_link_id uuid DEFAULT NULL::uuid)
 RETURNS void
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_eff_run uuid;
    v_eff_link uuid;
BEGIN
    -- P2c: for a TERMINAL resolution ('resolved'/'replayed'), compute the
    -- EFFECTIVE resolution refs (the value that WOULD be stored: the passed arg,
    -- else the value already on the row). If BOTH would be null the resolution is
    -- untraceable -> RAISE. 'rejected' and the non-terminal states stay lenient.
    IF p_status IN ('resolved','replayed') THEN
        SELECT coalesce(p_resolved_by_run_id, d.resolved_by_run_id),
               coalesce(p_resolved_by_output_link_id, d.resolved_by_output_link_id)
          INTO v_eff_run, v_eff_link
        FROM cp.dlq d
        WHERE d.dlq_id = p_dlq_id;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'resolve_dlq: no dlq row %', p_dlq_id;
        END IF;
        IF v_eff_run IS NULL AND v_eff_link IS NULL THEN
            RAISE EXCEPTION 'resolve_dlq: a terminal resolution (%) must be traceable to a resolved_by_run_id or resolved_by_output_link_id', p_status
                USING ERRCODE = 'P0001',
                      HINT = 'Pass resolved_by_run_id and/or resolved_by_output_link_id (or set them on a prior corrected/replayed step).';
        END IF;
    END IF;

    UPDATE cp.dlq
       SET status = p_status,
           resolved_by_run_id = coalesce(p_resolved_by_run_id, resolved_by_run_id),
           resolved_by_output_link_id = coalesce(p_resolved_by_output_link_id, resolved_by_output_link_id),
           replayed_at = CASE WHEN p_status IN ('replayed','resolved')
                              THEN clock_timestamp() ELSE replayed_at END,
           replay_run_id = coalesce(p_resolved_by_run_id, replay_run_id)
     WHERE dlq_id = p_dlq_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'resolve_dlq: no dlq row %', p_dlq_id;
    END IF;
END $function$

CREATE OR REPLACE FUNCTION cp.run_output_link(p_run_id uuid, p_edge_type text, p_target_path text DEFAULT NULL::text, p_content_hash text DEFAULT NULL::text)
 RETURNS uuid
 LANGUAGE plpgsql
 STABLE
AS $function$
DECLARE v_link uuid; v_n int;
BEGIN
  -- content_hash branch: EXACT (optionally further scoped by path).
  IF p_content_hash IS NOT NULL THEN
    SELECT count(*) INTO v_n FROM cp.lineage_link
     WHERE consumer_run_id=p_run_id AND edge_type=p_edge_type
       AND target_ref->>'content_hash'=p_content_hash
       AND (p_target_path IS NULL OR target_ref->>'path'=p_target_path);
    IF v_n = 0 THEN
      RAISE EXCEPTION 'run_output_link: no % output of run % at content_hash % (path %)',
        p_edge_type, p_run_id, p_content_hash, p_target_path;
    END IF;
    IF v_n > 1 THEN
      -- content_hash is part of the 5-part output-identity key, so >1 here means
      -- the (path, content_hash) pair still ties — only possible if path is NULL
      -- and the same content_hash exists at two paths. Fail loud rather than pick.
      RAISE EXCEPTION 'run_output_link: ambiguous — run % has % outputs of type % at content_hash %; pass p_target_path',
        p_run_id, v_n, p_edge_type, p_content_hash;
    END IF;
    SELECT lineage_link_id INTO v_link FROM cp.lineage_link
     WHERE consumer_run_id=p_run_id AND edge_type=p_edge_type
       AND target_ref->>'content_hash'=p_content_hash
       AND (p_target_path IS NULL OR target_ref->>'path'=p_target_path);
    RETURN v_link;
  END IF;

  -- path branch: EXACT-or-RAISE. >1 link at one path => ambiguous (the Codex P1
  -- / R2-A5b refeed dual). NO silent pick — caller must disambiguate by hash.
  IF p_target_path IS NOT NULL THEN
    SELECT count(*) INTO v_n FROM cp.lineage_link
     WHERE consumer_run_id=p_run_id AND edge_type=p_edge_type
       AND target_ref->>'path'=p_target_path;
    IF v_n = 0 THEN
      RAISE EXCEPTION 'run_output_link: no % output of run % at path %',
        p_edge_type, p_run_id, p_target_path;
    END IF;
    IF v_n > 1 THEN
      RAISE EXCEPTION 'run_output_link: ambiguous — run % has % outputs of type % at path %; pass p_content_hash',
        p_run_id, v_n, p_edge_type, p_target_path;
    END IF;
    SELECT lineage_link_id INTO v_link FROM cp.lineage_link
     WHERE consumer_run_id=p_run_id AND edge_type=p_edge_type
       AND target_ref->>'path'=p_target_path;
    RETURN v_link;
  END IF;

  -- no path / no hash: the run's sole output of that edge_type (010 F1).
  SELECT count(*) INTO v_n FROM cp.lineage_link
   WHERE consumer_run_id=p_run_id AND edge_type=p_edge_type;
  IF v_n = 0 THEN RAISE EXCEPTION 'run_output_link: no % output of run %', p_edge_type, p_run_id; END IF;
  IF v_n > 1 THEN RAISE EXCEPTION 'run_output_link: ambiguous — % has % outputs of type %; pass p_target_path', p_run_id, v_n, p_edge_type; END IF;
  SELECT lineage_link_id INTO v_link FROM cp.lineage_link
   WHERE consumer_run_id=p_run_id AND edge_type=p_edge_type;
  RETURN v_link;
END $function$

CREATE OR REPLACE FUNCTION cp.start_run(p_workflow_run_id text, p_pipeline_type text, p_domain text, p_dataset text, p_business_date date, p_trigger_type text, p_file_id uuid DEFAULT NULL::uuid, p_replay_of_run_id uuid DEFAULT NULL::uuid, p_orchestrator jsonb DEFAULT '{}'::jsonb)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE v_run uuid;
BEGIN
    INSERT INTO cp.run_log (workflow_run_id, trigger_type, replay_of_run_id,
                            pipeline_type, domain, dataset, business_date, file_id,
                            orchestrator_type, orchestrator_dag_id, orchestrator_run_id,
                            orchestrator_task_id, orchestrator_try_number,
                            orchestrator_map_index, orchestrator_url, orchestrator_payload)
    VALUES (p_workflow_run_id, p_trigger_type, p_replay_of_run_id,
            p_pipeline_type, p_domain, p_dataset, p_business_date, p_file_id,
            p_orchestrator->>'type', p_orchestrator->>'dag_id', p_orchestrator->>'run_id',
            p_orchestrator->>'task_id', nullif(p_orchestrator->>'try_number','')::int,
            nullif(p_orchestrator->>'map_index','')::int, p_orchestrator->>'url',
            coalesce(p_orchestrator, '{}'::jsonb))
    ON CONFLICT (workflow_run_id, pipeline_type, domain, dataset, business_date,
                 COALESCE(file_id, '00000000-0000-0000-0000-000000000000'::uuid))
        WHERE pipeline_type <> 'sink'
    DO UPDATE SET
        status = 'running', finished_at = NULL, error = NULL,
        orchestrator_type       = p_orchestrator->>'type',
        orchestrator_dag_id     = p_orchestrator->>'dag_id',
        orchestrator_run_id     = p_orchestrator->>'run_id',
        orchestrator_task_id    = p_orchestrator->>'task_id',
        orchestrator_try_number = nullif(p_orchestrator->>'try_number','')::int,
        orchestrator_map_index  = nullif(p_orchestrator->>'map_index','')::int,
        orchestrator_url        = p_orchestrator->>'url',
        orchestrator_payload    = coalesce(p_orchestrator, '{}'::jsonb)
    RETURNING run_id INTO v_run;
    RETURN v_run;
END $function$

CREATE OR REPLACE FUNCTION cp.start_stage(p_run_id uuid, p_stage text, p_attempt integer)
 RETURNS bigint
 LANGUAGE plpgsql
AS $function$
DECLARE v_id bigint;
BEGIN
    INSERT INTO cp.run_stage_log (run_id, stage, attempt, status)
    VALUES (p_run_id, p_stage, p_attempt, 'running')
    RETURNING stage_log_id INTO v_id;
    RETURN v_id;
END $function$

CREATE OR REPLACE FUNCTION cp.succeeded_runs(p_domain text, p_dataset text, p_business_date date, p_pipeline_type text)
 RETURNS SETOF uuid
 LANGUAGE sql
 STABLE
AS $function$
    SELECT run_id FROM cp.run_log
    WHERE domain=p_domain AND dataset=p_dataset AND business_date=p_business_date
      AND pipeline_type=p_pipeline_type AND status='succeeded'
    ORDER BY finished_at DESC NULLS LAST, seq DESC;
$function$

CREATE OR REPLACE FUNCTION cp.touch_artifact_catalogue_updated_at()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END $function$

CREATE OR REPLACE FUNCTION cp.trg_edge_type_matches_link()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
DECLARE v_link_type text;
BEGIN
    SELECT edge_type INTO v_link_type
    FROM cp.lineage_link WHERE lineage_link_id = NEW.lineage_link_id;
    IF v_link_type IS NULL THEN
        RAISE EXCEPTION 'edge references missing link %', NEW.lineage_link_id;
    END IF;
    -- edge_type must equal the parent link's, except the allowed annotation 'replay'
    IF NEW.edge_type <> v_link_type AND NEW.edge_type <> 'replay' THEN
        RAISE EXCEPTION 'edge edge_type % does not match parent link edge_type % (only annotation ''replay'' may differ)',
            NEW.edge_type, v_link_type;
    END IF;
    RETURN NEW;
END $function$

CREATE OR REPLACE FUNCTION cp.upsert_workflow_package_version(p_package_name text, p_domain text, p_version text, p_canonical_package jsonb, p_ol_json jsonb, p_status text DEFAULT 'draft'::text, p_description text DEFAULT NULL::text, p_approved_by text DEFAULT NULL::text)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_package_id uuid;
    v_version_id uuid;
    v_package_hash text;
    v_ol_hash text;
BEGIN
    IF p_status NOT IN ('draft', 'approved', 'active', 'retired') THEN
        RAISE EXCEPTION 'invalid workflow package status: %', p_status;
    END IF;

    INSERT INTO cp.workflow_package(package_name, domain, description)
    VALUES (p_package_name, p_domain, p_description)
    ON CONFLICT (package_name) DO UPDATE
        SET domain = EXCLUDED.domain,
            description = COALESCE(EXCLUDED.description, cp.workflow_package.description)
    RETURNING workflow_package_id INTO v_package_id;

    v_package_hash := encode(digest(p_canonical_package::text, 'sha256'), 'hex');
    v_ol_hash := encode(digest(p_ol_json::text, 'sha256'), 'hex');

    IF p_status = 'active' THEN
        UPDATE cp.workflow_package_version
        SET status = 'retired',
            retired_at = COALESCE(retired_at, now())
        WHERE workflow_package_id = v_package_id
          AND status = 'active'
          AND version <> p_version;
    END IF;

    INSERT INTO cp.workflow_package_version(
        workflow_package_id,
        version,
        canonical_package,
        ol_json,
        package_hash,
        ol_hash,
        status,
        approved_by,
        approved_at,
        activated_at,
        retired_at
    )
    VALUES (
        v_package_id,
        p_version,
        p_canonical_package,
        p_ol_json,
        v_package_hash,
        v_ol_hash,
        p_status,
        p_approved_by,
        CASE WHEN p_status IN ('approved', 'active') THEN now() ELSE NULL END,
        CASE WHEN p_status = 'active' THEN now() ELSE NULL END,
        CASE WHEN p_status = 'retired' THEN now() ELSE NULL END
    )
    ON CONFLICT (workflow_package_id, version) DO UPDATE
        SET canonical_package = EXCLUDED.canonical_package,
            ol_json = EXCLUDED.ol_json,
            package_hash = EXCLUDED.package_hash,
            ol_hash = EXCLUDED.ol_hash,
            status = EXCLUDED.status,
            approved_by = COALESCE(EXCLUDED.approved_by, cp.workflow_package_version.approved_by),
            approved_at = CASE
                WHEN EXCLUDED.status IN ('approved', 'active')
                THEN COALESCE(cp.workflow_package_version.approved_at, now())
                ELSE cp.workflow_package_version.approved_at
            END,
            activated_at = CASE
                WHEN EXCLUDED.status = 'active'
                THEN COALESCE(cp.workflow_package_version.activated_at, now())
                ELSE cp.workflow_package_version.activated_at
            END,
            retired_at = CASE
                WHEN EXCLUDED.status = 'retired'
                THEN COALESCE(cp.workflow_package_version.retired_at, now())
                ELSE NULL
            END
    RETURNING workflow_package_version_id INTO v_version_id;

    RETURN v_version_id;
END $function$

CREATE OR REPLACE FUNCTION cp.write_lineage_link(p_consumer_run_id uuid, p_edge_type text, p_target_ref jsonb, p_record_count bigint, p_edges jsonb, p_sink_type text DEFAULT NULL::text, p_transform_version text DEFAULT NULL::text)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE v_link uuid; v_edge jsonb; v_incoming jsonb; v_stored jsonb; v_edge_type text;
BEGIN
    IF jsonb_array_length(coalesce(p_edges,'[]'::jsonb)) = 0 THEN
        RAISE EXCEPTION 'write_lineage_link: at least one edge required (run %, type %)', p_consumer_run_id, p_edge_type;
    END IF;
    -- P1b: no edge_type smuggling. An edge's effective edge_type must match the
    -- link's, unless it is the allowed annotation 'replay'.
    FOR v_edge IN SELECT * FROM jsonb_array_elements(p_edges) LOOP
        v_edge_type := coalesce(v_edge->>'edge_type', p_edge_type);
        IF v_edge_type <> p_edge_type AND v_edge_type <> 'replay' THEN
            RAISE EXCEPTION 'write_lineage_link: edge edge_type % does not match link edge_type % (only annotation ''replay'' may differ)', v_edge_type, p_edge_type;
        END IF;
    END LOOP;
    INSERT INTO cp.lineage_link (consumer_run_id, edge_type, sink_type, target_ref, transform_version, record_count)
    VALUES (p_consumer_run_id, p_edge_type, p_sink_type, p_target_ref, p_transform_version, p_record_count)
    ON CONFLICT (consumer_run_id, edge_type,
                 COALESCE(sink_type, ''),
                 COALESCE((target_ref->>'path'), ''),
                 COALESCE((target_ref->>'content_hash'), '')) DO NOTHING
    RETURNING lineage_link_id INTO v_link;
    IF v_link IS NULL THEN   -- link already exists: idempotent reuse path
        SELECT lineage_link_id INTO v_link FROM cp.lineage_link
        WHERE consumer_run_id = p_consumer_run_id AND edge_type = p_edge_type
          AND COALESCE(sink_type, '') = COALESCE(p_sink_type, '')
          AND COALESCE(target_ref->>'path', '') = COALESCE(p_target_ref->>'path', '')
          AND COALESCE(target_ref->>'content_hash', '') = COALESCE(p_target_ref->>'content_hash', '');

        -- F5: the reuse is idempotent ONLY if the supplied edge set matches the
        -- stored one. Compare the disambiguating fields as an ORDER-INDEPENDENT
        -- multiset (sorted jsonb array). A mismatch (different count or content)
        -- means a non-idempotent reuse that would silently lose lineage -> RAISE.
        SELECT jsonb_agg(e ORDER BY e::text) INTO v_incoming FROM (
            SELECT jsonb_build_object(
                'upstream_run_id', nullif(elem->>'upstream_run_id',''),
                'source_file_id', nullif(elem->>'source_file_id',''),
                'input_slot', coalesce((elem->>'input_slot')::int, 0),
                'edge_type', coalesce(elem->>'edge_type', p_edge_type),
                'upstream_lineage_link_id', nullif(elem->>'upstream_lineage_link_id',''),
                'record_count', (elem->>'record_count')::bigint
            ) AS e
            FROM jsonb_array_elements(p_edges) AS elem
        ) inc;
        SELECT jsonb_agg(e ORDER BY e::text) INTO v_stored FROM (
            SELECT jsonb_build_object(
                'upstream_run_id', upstream_run_id::text,
                'source_file_id', source_file_id::text,
                'input_slot', coalesce(input_slot, 0),
                'edge_type', edge_type,
                'upstream_lineage_link_id', upstream_lineage_link_id::text,
                'record_count', record_count
            ) AS e
            FROM cp.lineage_edge WHERE lineage_link_id = v_link
        ) sto;
        IF v_incoming IS DISTINCT FROM v_stored THEN
            RAISE EXCEPTION 'write_lineage_link: link exists with a different edge set (non-idempotent reuse)';
        END IF;
        RETURN v_link;
    END IF;
    FOR v_edge IN SELECT * FROM jsonb_array_elements(p_edges) LOOP
        INSERT INTO cp.lineage_edge (lineage_link_id, upstream_run_id, upstream_lineage_link_id,
                                     source_file_id, input_slot, edge_type, source_ref, record_count)
        VALUES (v_link,
                nullif(v_edge->>'upstream_run_id','')::uuid,
                nullif(v_edge->>'upstream_lineage_link_id','')::uuid,
                nullif(v_edge->>'source_file_id','')::uuid,
                coalesce((v_edge->>'input_slot')::int, 0),
                coalesce(v_edge->>'edge_type', p_edge_type),
                v_edge->'source_ref',
                (v_edge->>'record_count')::bigint);
    END LOOP;
    RETURN v_link;
END $function$

CREATE OR REPLACE FUNCTION cp.write_link_then_rows(p_consumer_run_id uuid, p_edge_type text, p_target_ref jsonb, p_record_count bigint, p_edges jsonb, p_rows jsonb, p_sink_type text DEFAULT NULL::text, p_transform_version text DEFAULT NULL::text, p_source_file_id uuid DEFAULT NULL::uuid)
 RETURNS uuid
 LANGUAGE plpgsql
AS $function$
DECLARE v_link uuid; v_dataset text; v_wfid text; v_row jsonb; v_exists boolean;
        v_has_src_col boolean; v_has_out_col boolean;
BEGIN
    SELECT dataset, workflow_run_id INTO v_dataset, v_wfid
    FROM cp.run_log WHERE run_id = p_consumer_run_id;
    IF v_dataset IS NULL THEN
        RAISE EXCEPTION 'write_link_then_rows: no run_log row for consumer_run_id %', p_consumer_run_id;
    END IF;
    IF to_regclass('ods.' || quote_ident(v_dataset)) IS NULL THEN
        RAISE EXCEPTION 'write_link_then_rows: target table ods.% does not exist', v_dataset;
    END IF;
    v_link := cp.write_lineage_link(p_consumer_run_id, p_edge_type, p_target_ref,
                                    p_record_count, p_edges, p_sink_type, p_transform_version);
    -- IDEMPOTENT RETRY GUARD (008): rows belong to the link. If the link already
    -- has target rows, this is a repeat of an identical write — do not double.
    EXECUTE format('SELECT EXISTS (SELECT 1 FROM ods.%I WHERE _ods_lineage_link_id = $1)', v_dataset)
        INTO v_exists USING v_link;
    IF v_exists THEN
        RETURN v_link;
    END IF;
    -- PER-TABLE best-effort column detection (mirrors the 016 pattern). Stamp a
    -- column only when the target table actually carries it; otherwise omit it
    -- from the INSERT so pre-016 tables behave exactly as the 008 body.
    --   _ods_source_file_id (016): row-level file attribution.
    --   _ods_output_link_id (018): the new-name mirror of the link id.
    SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
         WHERE table_schema = 'ods' AND table_name = v_dataset
           AND column_name = '_ods_source_file_id')
      INTO v_has_src_col;
    SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
         WHERE table_schema = 'ods' AND table_name = v_dataset
           AND column_name = '_ods_output_link_id')
      INTO v_has_out_col;
    FOR v_row IN SELECT value FROM jsonb_array_elements(p_rows) LOOP
        IF v_has_src_col AND v_has_out_col THEN
            EXECUTE format('INSERT INTO ods.%I (payload, _ods_workflow_run_id, _ods_lineage_link_id, _ods_source_file_id, _ods_output_link_id) VALUES ($1,$2,$3,$4,$3)', v_dataset)
                USING v_row, v_wfid, v_link, p_source_file_id;
        ELSIF v_has_out_col THEN
            EXECUTE format('INSERT INTO ods.%I (payload, _ods_workflow_run_id, _ods_lineage_link_id, _ods_output_link_id) VALUES ($1,$2,$3,$3)', v_dataset)
                USING v_row, v_wfid, v_link;
        ELSIF v_has_src_col THEN
            EXECUTE format('INSERT INTO ods.%I (payload, _ods_workflow_run_id, _ods_lineage_link_id, _ods_source_file_id) VALUES ($1,$2,$3,$4)', v_dataset)
                USING v_row, v_wfid, v_link, p_source_file_id;
        ELSE
            EXECUTE format('INSERT INTO ods.%I (payload, _ods_workflow_run_id, _ods_lineage_link_id) VALUES ($1,$2,$3)', v_dataset)
                USING v_row, v_wfid, v_link;
        END IF;
    END LOOP;
    RETURN v_link;
END $function$

CREATE OR REPLACE FUNCTION cp.write_reconciliation_check(p_run_id uuid, p_check_type text, p_source_count bigint, p_accounted_count bigint, p_metrics jsonb DEFAULT NULL::jsonb)
 RETURNS void
 LANGUAGE plpgsql
AS $function$
DECLARE v_disc bigint; v_status text;
BEGIN
    v_disc := p_source_count - p_accounted_count;
    v_status := CASE WHEN v_disc = 0 THEN 'ok'
                     WHEN v_disc > 0 THEN 'breach'
                     ELSE 'double_count' END;
    INSERT INTO cp.reconciliation_log (run_id, check_type, source_count, accounted_count, discrepancy, status, metrics)
    VALUES (p_run_id, p_check_type, p_source_count, p_accounted_count, v_disc, v_status, p_metrics);
END $function$

CREATE TRIGGER trg_artifact_catalogue_updated_at BEFORE UPDATE ON cp.artifact_catalogue FOR EACH ROW EXECUTE FUNCTION cp.touch_artifact_catalogue_updated_at();
CREATE TRIGGER edge_type_matches_link BEFORE INSERT ON cp.lineage_edge FOR EACH ROW EXECUTE FUNCTION cp.trg_edge_type_matches_link();

CREATE INDEX IF NOT EXISTS ix_api_idempotency_log_operation_created ON cp.api_idempotency_log USING btree (operation, created_at DESC);
CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_created ON cp.artifact_catalogue USING btree (created_at DESC, artifact_type, uri);
CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_domain_dataset_date ON cp.artifact_catalogue USING btree (domain, dataset, business_date);
CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_output_link ON cp.artifact_catalogue USING btree (output_link_id);
CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_package ON cp.artifact_catalogue USING btree (workflow_package_version_id);
CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_source_file ON cp.artifact_catalogue USING btree (source_file_id);
CREATE INDEX IF NOT EXISTS ix_artifact_catalogue_workflow ON cp.artifact_catalogue USING btree (workflow_run_id);
CREATE INDEX IF NOT EXISTS idx_dlq_replay_run ON cp.dlq USING btree (replay_run_id);
CREATE INDEX IF NOT EXISTS idx_dlq_run ON cp.dlq USING btree (run_id);
CREATE INDEX IF NOT EXISTS idx_lineage_edge_link ON cp.lineage_edge USING btree (lineage_link_id);
CREATE INDEX IF NOT EXISTS idx_lineage_edge_srcfile ON cp.lineage_edge USING btree (source_file_id);
CREATE INDEX IF NOT EXISTS idx_lineage_edge_upstream ON cp.lineage_edge USING btree (upstream_run_id);
CREATE INDEX IF NOT EXISTS ix_lineage_edge_link_slot ON cp.lineage_edge USING btree (lineage_link_id, input_slot, lineage_edge_id);
CREATE INDEX IF NOT EXISTS ix_lineage_edge_upstream_output ON cp.lineage_edge USING btree (upstream_lineage_link_id);
CREATE INDEX IF NOT EXISTS idx_lineage_link_run ON cp.lineage_link USING btree (consumer_run_id);
CREATE INDEX IF NOT EXISTS ix_lineage_link_run_created ON cp.lineage_link USING btree (consumer_run_id, created_at, edge_type);
CREATE UNIQUE INDEX IF NOT EXISTS uq_lineage_link_target ON cp.lineage_link USING btree (consumer_run_id, edge_type, COALESCE(sink_type, ''::text), COALESCE((target_ref ->> 'path'::text), ''::text), COALESCE((target_ref ->> 'content_hash'::text), ''::text));
CREATE INDEX IF NOT EXISTS idx_reconciliation_log_run ON cp.reconciliation_log USING btree (run_id);
CREATE INDEX IF NOT EXISTS idx_run_log_discovery ON cp.run_log USING btree (domain, dataset, business_date, pipeline_type, finished_at DESC NULLS LAST, run_id DESC) WHERE (status = 'succeeded'::text);
CREATE INDEX IF NOT EXISTS idx_run_log_file ON cp.run_log USING btree (file_id);
CREATE INDEX IF NOT EXISTS idx_run_log_replay_of ON cp.run_log USING btree (replay_of_run_id);
CREATE INDEX IF NOT EXISTS ix_run_log_discovery_seq ON cp.run_log USING btree (domain, dataset, business_date, pipeline_type, finished_at DESC, seq DESC) WHERE (status = 'succeeded'::text);
CREATE INDEX IF NOT EXISTS ix_run_log_orchestrator_run ON cp.run_log USING btree (orchestrator_type, orchestrator_dag_id, orchestrator_run_id);
CREATE INDEX IF NOT EXISTS ix_run_log_orchestrator_task ON cp.run_log USING btree (orchestrator_type, orchestrator_dag_id, orchestrator_run_id, orchestrator_task_id);
CREATE INDEX IF NOT EXISTS ix_run_log_workflow_finished_seq ON cp.run_log USING btree (workflow_run_id, finished_at DESC NULLS LAST, seq DESC);
CREATE INDEX IF NOT EXISTS ix_run_log_workflow_package_version ON cp.run_log USING btree (workflow_package_version_id);
CREATE INDEX IF NOT EXISTS ix_run_log_workflow_started ON cp.run_log USING btree (workflow_run_id, started_at, pipeline_type, dataset);
CREATE UNIQUE INDEX IF NOT EXISTS uq_run_identity ON cp.run_log USING btree (workflow_run_id, pipeline_type, domain, dataset, business_date, COALESCE(file_id, '00000000-0000-0000-0000-000000000000'::uuid)) WHERE (pipeline_type <> 'sink'::text);
CREATE INDEX IF NOT EXISTS idx_run_stage_log_run ON cp.run_stage_log USING btree (run_id);
CREATE INDEX IF NOT EXISTS ix_run_stage_log_run_started ON cp.run_stage_log USING btree (run_id, started_at, stage_log_id);
CREATE INDEX IF NOT EXISTS ix_target_compaction_audit_output ON cp.target_compaction_audit USING btree (inactive_output_link_id);
CREATE INDEX IF NOT EXISTS ix_target_compaction_audit_run ON cp.target_compaction_audit USING btree (compaction_run_id);
CREATE INDEX IF NOT EXISTS ix_target_compaction_audit_slice ON cp.target_compaction_audit USING btree (domain, dataset, business_date);
CREATE INDEX IF NOT EXISTS ix_workflow_package_domain_name ON cp.workflow_package USING btree (domain, package_name);
CREATE INDEX IF NOT EXISTS ix_workflow_package_version_created ON cp.workflow_package_version USING btree (workflow_package_id, created_at DESC);
CREATE INDEX IF NOT EXISTS ix_workflow_package_version_status ON cp.workflow_package_version USING btree (workflow_package_id, status);
CREATE UNIQUE INDEX IF NOT EXISTS uq_workflow_package_one_active ON cp.workflow_package_version USING btree (workflow_package_id) WHERE (status = 'active'::text);
CREATE INDEX IF NOT EXISTS ix_business_date_order_merge_ods_lineage ON ods.business_date_order_merge USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_business_date_order_merge_ods_output ON ods.business_date_order_merge USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_business_date_order_merge_ods_workflow ON ods.business_date_order_merge USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_business_date_order_summary_ods_lineage ON ods.business_date_order_summary USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_business_date_order_summary_ods_output ON ods.business_date_order_summary USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_business_date_order_summary_ods_workflow ON ods.business_date_order_summary USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_customer_reference_silver_ods_lineage ON ods.customer_reference_silver USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_customer_reference_silver_ods_output ON ods.customer_reference_silver USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_customer_reference_silver_ods_workflow ON ods.customer_reference_silver USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_customer_transaction_ods_lineage ON ods.customer_transaction USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_customer_transaction_ods_output ON ods.customer_transaction USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_customer_transaction_ods_workflow ON ods.customer_transaction USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_customer_transaction_daily_ods_lineage ON ods.customer_transaction_daily USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_customer_transaction_daily_ods_output ON ods.customer_transaction_daily USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_customer_transaction_daily_ods_workflow ON ods.customer_transaction_daily USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_enriched_order_merge_ods_lineage ON ods.enriched_order_merge USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_enriched_order_merge_ods_output ON ods.enriched_order_merge USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_enriched_order_merge_ods_workflow ON ods.enriched_order_merge USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_incremental_order_merge_ods_lineage ON ods.incremental_order_merge USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_incremental_order_merge_ods_output ON ods.incremental_order_merge USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_incremental_order_merge_ods_workflow ON ods.incremental_order_merge USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS idx_orders_link ON ods.orders USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_orders_ods_lineage ON ods.orders USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_orders_ods_output ON ods.orders USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_orders_ods_workflow ON ods.orders USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_ods_lineage ON ods.policy_claim USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_ods_output ON ods.policy_claim USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_ods_workflow ON ods.policy_claim USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_daily_ods_lineage ON ods.policy_claim_daily USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_daily_ods_output ON ods.policy_claim_daily USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_daily_ods_workflow ON ods.policy_claim_daily USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_daily_dlq_ods_lineage ON ods.policy_claim_daily_dlq USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_daily_dlq_ods_output ON ods.policy_claim_daily_dlq USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_daily_dlq_ods_workflow ON ods.policy_claim_daily_dlq USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_dlq_ods_lineage ON ods.policy_claim_dlq USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_dlq_ods_output ON ods.policy_claim_dlq USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_policy_claim_dlq_ods_workflow ON ods.policy_claim_dlq USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS ix_silver_incremental_order_merge_ods_lineage ON ods.silver_incremental_order_merge USING btree (_ods_lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_silver_incremental_order_merge_ods_output ON ods.silver_incremental_order_merge USING btree (_ods_output_link_id);
CREATE INDEX IF NOT EXISTS ix_silver_incremental_order_merge_ods_workflow ON ods.silver_incremental_order_merge USING btree (_ods_workflow_run_id, row_id);
CREATE INDEX IF NOT EXISTS idx_target_visibility_file ON ods.target_visibility USING btree (file_id);
CREATE INDEX IF NOT EXISTS idx_target_visibility_link ON ods.target_visibility USING btree (lineage_link_id);
CREATE INDEX IF NOT EXISTS ix_target_visibility_producer_status ON ods.target_visibility USING btree (producer_run_id, status);
CREATE UNIQUE INDEX IF NOT EXISTS uq_target_visibility_active ON ods.target_visibility USING btree (domain, dataset, business_date, sink_type, target_name, replacement_scope, replacement_key) WHERE (status = 'Y'::bpchar);
