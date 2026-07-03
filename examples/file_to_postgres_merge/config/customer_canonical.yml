name: customer_canonical
version: 1
domain: developer_example
dataset: customer
input:
  format: json
  required_columns:
    - customer_id
    - customer_name
    - segment
canonical:
  primary_key:
    - customer_id
  columns:
    customer_id: text
    customer_name: text
    segment: text
rules:
  - trim customer_id
  - trim customer_name
  - lower segment

