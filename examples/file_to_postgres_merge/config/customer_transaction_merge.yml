name: customer_transaction_merge
version: 1
domain: developer_example
dataset: dev_customer_transaction_merge
inputs:
  customer:
    dataset: customer
    join_key: customer_id
  transaction:
    dataset: transaction
    join_key: customer_id
merge:
  type: inner_join
  output_key:
    - transaction_id
  output_columns:
    - business_date
    - transaction_id
    - customer_id
    - customer_name
    - segment
    - amount

