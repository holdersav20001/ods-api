name: dev_customer_transaction_postgres_sink
version: 1
domain: developer_example
dataset: dev_customer_transaction_merge
sink:
  type: postgres
  target_table: ods.dev_customer_transaction_merge
  replacement_scope: business_key
  business_key:
    - transaction_id

