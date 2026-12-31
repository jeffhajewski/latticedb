# Reading committed changefeed transactions

A Zig client can opt in to reading one complete graph transaction at a time.
Enable tracking from a writable, quiescent handle while holding the database
write guard. Hold the database read guard for each read.

```zig
try db.enableChangeTransactions();

var after: ?u64 = 0;
while (try db.readChangeTransaction(after, 1024)) |value| {
    var batch = value;
    defer batch.deinit();
    const last = batch.records[batch.records.len - 1].sequence;
    try projection.applyAndCheckpoint(batch.records, last);
    after = last;
}
```

Events in a batch are in increasing sequence order. A no-event commit produces
no batch. A null result means the reader is at the current tail. The caller owns
the returned batch and frees it with `deinit()`. The caller also owns its
projection checkpoint and retry semantics.

| Cursor | Behavior |
| --- | --- |
| `0` | Read continuously from the origin. |
| Last sequence of an applied complete batch | Resume at the next event, with continuity required. |
| `null` | Start exactly at the retained floor. A nonempty floor must be certified as an original transaction start. |

`HistoryGap` reports lost continuity or a floor that cannot be certified.
An interior or future cursor and a zero limit return `InvalidPosition`.
`BatchTooLarge` leaves the cursor unchanged, so the caller can retry with a
larger limit. Tracking is unavailable before enrollment or at legacy events
that lack transaction boundaries. A disabled feed returns `ChangefeedOff`.
A gap may require reconciling against a trusted snapshot.

Retention still counts individual events. When it drops a transaction's head,
the timestamp on the surviving suffix serves event-level readers. It does not
certify a whole transaction. A null cursor can therefore return `HistoryGap`
even if a later whole batch remains. An off/on discontinuity also invalidates
the existing floor certificate. The first new nonempty floor remains
uncertified until retention reaches a boundary it can certify. A sequence
reserved for that discontinuity cannot act as an explicit resume cursor.

The optional stream metadata key `\x00changefeed.transaction_floor` holds
one little-endian u64. Absence means untracked. Zero means no certificate.
A positive certificate is accepted only when it equals the actual floor.
Enrollment certifies an untouched floor of 1. Retention updates the key before
rewriting a surviving event's timestamp and only on a tracked database. The
existing checkpoint and recovery paths carry forward the tree update. If an
older writer advances the floor without keeping the metadata current, the
certificate no longer matches. The event encoding, WAL payloads and C ABI
stay the same.
