# Architecture

`fuel-streams-ng` has two pieces:

1. a library that models Fuel stream subscriptions as Rust algebraic data
   types
2. a prototype publisher that embeds Fuel Core and publishes matching data to
   NATS JetStream

## ADT-Based Subject Model

`src/lib.rs` defines the stream contract.

The central type is `Streams`, an enum whose variants describe the top-level
Fuel data families:

- `Blocks`
- `Transactions`
- `Inputs`
- `Outputs`
- `Receipts`
- `UTXOs`
- `Logs`
- `ById`

Nested enums such as `TransactionKind`, `InputKind`, `OutputKind`,
`ReceiptKind`, `UTXOKind`, and `Identifier` encode the allowed subcategories.

Each enum implements `Display`, which serializes the typed subscription into a
NATS subject. Optional fields become NATS wildcards:

- `None` inside a structured subject becomes `*`
- completely open subject families become `>`

This lets callers construct subjects through Rust values instead of manually
concatenating strings. Invalid categories are harder to express because the
compiler constrains the available variants.

## Subject Grammar

The prototype currently exposes these subject families:

```text
blocks.{producer}.{height}
transactions.{block_height}.{tx_index}.{tx_id}.{status}.{kind}
inputs.{tx_id}.{index}.{kind...}
outputs.{tx_id}.{index}.{kind...}
receipts.{tx_id}.{index}.{kind...}
utxos.{kind...}
logs.{block_height}.{tx_id}.{receipt_index}.{log_id}
by_id.{category}.{identifier_kind}.{identifier}
```

Open subscriptions use NATS wildcards:

```text
transactions.>
transactions.*.*.*.success.script
receipts.{tx_id}.>
outputs.*.*.coin.*.{asset_id}
```

## Publisher Runtime

`src/main.rs` runs a prototype publisher composed of three subsystems:

- `FuelCoreSystem` starts Fuel Core from the normal Fuel Core CLI config.
- `NATSSystem` starts a local `nats-server -js` process.
- `PublisherSystem` creates the JetStream stream and publishes imported block
  data.

The publisher subscribes to Fuel Core's block importer. For each imported
block, it:

1. reads transactions from the block
2. derives transaction IDs and statuses
3. converts each transaction into a typed `Streams::Transactions` subject
4. serializes the transaction as JSON
5. fetches receipts and converts supported receipt variants into
   `Streams::Receipts` subjects
6. publishes each message to NATS JetStream

## Data Flow

```text
Fuel peer network
  -> embedded Fuel Core node
  -> block importer subscription
  -> Fuel transaction and receipt values
  -> Rust ADT stream model
  -> NATS subject string
  -> JetStream stream named "fuel"
  -> downstream consumers
```

## Safety Boundary

The safety goal is API-level correctness, not memory safety beyond normal Rust
guarantees.

The library narrows the topic surface by making the stream grammar explicit in
types. Consumers can still subscribe with raw NATS subjects if they want to, but
the intended API guides them toward valid Fuel-specific subscription shapes.

## Future Work

- Split publisher configuration from Fuel Core CLI wiring.
- Add consumer examples for typed subscriptions.
- Publish block, input, output, UTXO, log, and `by_id` messages consistently.
- Define payload schemas for every subject family.
- Add replay/backfill semantics for late subscribers.
- Add CI and version the stream contract.
