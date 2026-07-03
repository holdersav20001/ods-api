name: transaction_canonical
version: 1
domain: developer_example
dataset: transaction
input:
  format: json
  required_columns:
    - transaction_id
    - customer_id
    - amount
canonical:
  primary_key:
    - transaction_id
  columns:
    transaction_id: text
    customer_id: text
    amount: numeric
rules:
  - trim transaction_id
  - trim customer_id
  - cast amount to numeric

