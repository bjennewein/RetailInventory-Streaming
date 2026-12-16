# RetailInventory-Streaming

A fictional retailer sells the same products in stores and online. An online order draws from its fulfillment store, so an outdated balance can lead to overselling or missed sales. This proof of concept uses Kafka to record each movement and managed Apache Flink to show the remaining units and low-stock status for each store and product.

**Manual validation.** The project owner confirmed a successful end-to-end run on Confluent Cloud Kafka and managed Flink SQL. The walkthrough below lists expected checkpoints for reproduction. No performance benchmarks were collected as part of this review.

## Architecture

```mermaid
flowchart LR
    P["Python producer"] -->|Synthetic movements| K[("Kafka inventory_events")]
    K --> C["Python consumer and history check"]
    K -->|Earliest retained offset| F["Managed Flink SQL"]
    F -->|Group by store and product| R["Live SQL results"]
    R --> B["Remaining units"]
    R --> L["Low stock below 10"]
```

The [Python CLI](inventory.py) uses Python 3.14.11 and [confluent-kafka 2.16.2](requirements.txt). Confluent Cloud hosts Kafka and Flink. The consumer reads a bounded snapshot and exits. The SQL query runs continuously.

## Event contract

The append-only topic uses a UTF-8 key in the form `store_id|product_id`, for example `STORE-001|SKU-001`. This identifies the inventory affected by both sales channels. A single partition gives the demo one ordered sequence of offsets. The UTF-8 value is plain JSON without Schema Registry framing.

Illustrative online purchase using synthetic data

```json
{
  "event_id": "evt-000017",
  "event_time": "2026-01-01T12:00:00+00:00",
  "store_id": "STORE-001",
  "product_id": "SKU-001",
  "event_type": "PURCHASE",
  "channel": "ONLINE",
  "quantity": 30
}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `event_id` | String | Deterministic sequence ID within the scenario |
| `event_time` | String | UTC timestamp generated at publication |
| `store_id`, `product_id` | Strings | Fulfillment location and SKU |
| `event_type` | String | `INITIAL`, `PURCHASE` or `DELIVERY` |
| `channel` | String | `SYSTEM`, `STORE`, `ONLINE` or `WAREHOUSE` |
| `quantity` | Positive integer | Units moved |

All stores, products and transactions are synthetic. No customer records are used.

## How Flink maintains inventory

[The SQL](flink/demo.sql) casts raw bytes to strings, extracts JSON fields and checks the composite key against the payload. It filters out unknown movement types and missing or nonpositive quantities. Each initialization or delivery adds units. Each purchase subtracts units.

An unwindowed `SUM` grouped by store and product keeps a running balance for each pair. A time window would discard earlier movements needed for the current balance. The query evaluates `remaining_inventory < 10` on each updated balance. Replenishment clears the flag once the balance reaches 10 or more. Results appear in the SQL workspace without a separate output topic.

## Setup

From the repository root on macOS or Linux, use Python 3.14.11 to create the local environment.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

**Offline results — 5 of 5 tests passed.** The [test suite](tests/test_demo.py) checks all 15 balances and threshold transitions, repeated steps, interrupted initialization, invalid history, failed delivery and configuration parsing. It uses mocked Kafka clients, in-memory configuration and SQLite with adapted SQL decoding syntax. These tests run without credentials and do not validate the managed Flink dialect.

### Cloud prerequisites

- Use a Confluent Cloud Kafka cluster and a managed Flink compute pool in the same environment and region. Select the cluster database in the SQL workspace. You need permission to create the table and run queries.
- Keep a Confluent Kafka Python client properties file outside the repository. Use one `name=value` setting per line, including bootstrap servers, `security.protocol=SASL_SSL`, SASL mechanism and credentials for topic metadata, read and write access.
- [Configuration loading](config.py) uses `--config` first, then the optional `BANK_KAFKA_CONFIG` environment variable, then `~/Downloads/ccloud-python-client/client.properties`. No other project is required. For a custom path, append `--config /path/to/client.properties` to each CLI command.

## Reproduce the demonstration

1. Use a fresh, dedicated topic. Run the first statement in [flink/demo.sql](flink/demo.sql) only if `inventory_events` is absent. This creates the one-partition topic. For an existing demo topic, verify the raw key and value formats, append mode and complete history.
2. Run the second statement separately, keeping the `earliest-offset` hint. Leave it running to see changes. Starting it later also includes retained initialization events.
3. Run the commands below individually. Wait for each expected SQL result before proceeding. The CLI reports the **prior** event count before writing. Use `consume` at any point to inspect the updated count.

### Expected results for STORE-001 and SKU-001

| Command | Movement | Events after command | Units | Low stock |
| --- | --- | ---: | ---: | --- |
| `python inventory.py consume` | Check empty topic | 0 | — | — |
| `python inventory.py init` | Seed 3 stores × 5 products | 15 | 100 | false |
| `python inventory.py store` | Sell 60 in store | 16 | 40 | false |
| `python inventory.py online` | Fulfill 30 online | 17 | 10 | false |
| `python inventory.py low` | Sell 1 in store | 18 | 9 | true |
| `python inventory.py delivery` | Receive 25 | 19 | 34 | false |
| `python inventory.py consume` | Inspect final history | 19 | 34 | false |

The target balance follows **100 → 40 → 10 → 9 → 34**. Check that the other 14 balances stay at 100. Inspect the flag at 9 before running delivery. Stop the Flink query when finished.

## Replay, trade-offs and limits

- Run one writer at a time. Before each write, the CLI verifies the retained sequence from offset zero. Completed steps do nothing and partial initialization resumes at the first missing event. After uncertain delivery, let the writer exit and inspect history with `consume` before retrying.
- Restarting the query rebuilds balances from retained records. To repeat all steps from zero, use a fresh dedicated topic with the same name in an isolated cluster or change the topic name consistently in the CLI and SQL.
- The full-history check is practical for 19 events. It requires intact offsets and does not protect against concurrent writers. Flink counts every accepted movement, including duplicates.
- The flag shows stock status. Preventing overselling would also require order acceptance controls. Reservations, returns, transfers, external alerts and production application authorization are outside scope.

## Conceptual extensions

Neither extension is implemented.

- **Tableflow** could expose the Kafka movement history as an Iceberg table for analyzing stockout frequency and replenishment patterns.
- **Lightning Tables** could serve current inventory lookups after writing Flink balances to an upsert topic keyed by store and product.

## Acknowledgment

OpenAI Codex assisted with implementation, offline testing and documentation. The project owner performed the manual cloud validation.
