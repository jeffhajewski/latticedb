# Transaction-aware changefeed reads

LatticeDB's changefeed records every committed graph change as an ordered
event stream (`readChanges`). On top of that, a database can opt into
**transaction-aware reads**: the feed then also tells consumers where one
committed transaction ends and the next begins, and can durably certify each
complete transaction with a consistency digest.

## Enabling

```zig
try db.enableChangeTransactions(); // complete-transaction batch reads
try db.enableChangefeedAnchors();  // optional: durable per-transaction digests
```

Both are opt-in and additive. A database that enables neither behaves exactly
as before, and one that enables only the first never grows anchor metadata.
Enrollment requires a writable database with no open write transaction.
Anchor enrollment is only accepted when the feed is empty or its retained
history has been dropped entirely; a retained prefix that begins in the
middle of a transaction cannot be certified and returns `HistoryGap` —
reconcile it from a new trusted snapshot instead.

## Reading complete transactions

`db.readChangeTransaction(after, max_events)` returns one owned batch holding
exactly one complete committed transaction (oldest event first), `null` at the
current end, or an explicit error:

| Input or result | Meaning |
|---|---|
| `after = null` | Start at the retained floor. A floor that is not a certified transaction boundary returns `HistoryGap`. |
| `after = 0` | Require continuity from the origin of the event sequence. |
| `after = <last sequence of a returned batch>` | Continue with the next complete transaction. |
| `HistoryGap` | Retention or a disabled interval prevents the requested continuity claim. |
| `InvalidPosition` | The position lies beyond the history, inside a transaction, or the limit is zero. |
| `BatchTooLarge` | The complete transaction exceeds `max_events`; the caller keeps its cursor. |
| `TrackingUnavailable` | Transaction reads are not enabled on this database. |
| `ChangefeedOff` | The changefeed is disabled (`retention = .off`). |

The caller must hold the database read guard, as for other reads, and dispose
every returned batch with `deinit()`. Rolled-back transactions never appear:
only committed transactions enter the feed. Events are ordered strictly by
sequence, and a batch is always a whole transaction — never a prefix of one.

The transaction reader works from transaction markers in the feed itself; it
does not depend on anchors, so the two features can be used independently.

## Anchors: durable transaction digests

With anchors enabled, each committed transaction also gets an **anchor**: a
small durable record (`first`, `last`, `event count`, `previous_digest`,
`digest`) stored in the meta tree and written to the WAL in the same commit
as the transaction's events, so a crash and replay restore it verbatim.

`db.readChangefeedAnchor(at_or_before)` returns the greatest retained anchor at
or before a position (the latest when `null`), and `db.changefeedAnchorStatus()`
audits the retained chain: predecessor links, boundary coverage and a
recomputation of every retained anchor's digest from the retained events.

The digest is SHA-256 over a canonical form of the transaction's events in
which each symbol is identified by the order of its first appearance in the
transaction rather than by its physical symbol id. Symbol ids are physical:
after a crash, replay may re-intern names under different ids. The canonical
form therefore verifies **the same logical transaction identically before and
after recovery**. The canonical form identifies a symbol by its first-appearance
position, not by name, so the digest covers the event sequence and the
symbol-usage pattern of the transaction. It is an unkeyed consistency check —
it detects accidental divergence of events and tampered metadata, but it is not
a cryptographic authenticity guarantee against a malicious writer.

## Retention

Retention policies (`keep_all`, `keep_last`, `keep_for_ms`, `off`) apply to
the event stream as before. When retention trims events, the floor moves and
the anchor chain is truncated at the floor: anchors of transactions that are
not wholly retained are removed. Every retained anchor remains independently
verifiable from retained data alone — its digest does not depend on trimmed
history. A transaction whose head was trimmed is never represented as
complete: it has no anchor, the audit reports the unanchored prefix, and
transaction reads starting at such a floor report `HistoryGap`. A consumer
whose position has been trimmed is told so (`HistoryGap` / `ChangesTrimmed`)
rather than silently skipped ahead.

## What this is not

The feature provides ordering and completeness within the retained history,
plus consistency digests. It does not provide exactly-once delivery to
consumers, automatic replication, or cryptographic authenticity; those remain
application-level concerns. Consumer checkpointing is the last sequence of a
returned batch (with the retained anchor at or before it) within the current
retained history.

## Tests

`tests/integration/lcf_changefeed_anchor_test.zig`,
`tests/integration/lcf_changefeed_retention_test.zig` and
`tests/crash/lcf_changefeed_symbols_test.zig` cover enrollment, batch
boundaries across retention cuts, anchor chain audit, replay after symbol-id
remapping, and process-kill recovery of anchored transactions.
