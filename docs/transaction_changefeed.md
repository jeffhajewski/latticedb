# Reading committed changefeed transactions

A Zig client can opt in to reading one complete graph transaction at a time.
Enable tracking from a writable handle with no active writer. Callers sharing a
Zig `*Database` across threads must provide exclusive access during enrollment
and prevent concurrent mutations during each transaction read.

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
even if a later whole batch remains. Reactivating a tracked feed reserves a
sequence for the gap and raises the floor past it. A null cursor returns null
until the first complete transaction arrives at that floor, then reads that
transaction. The reserved sequence and older cursors that cross the gap return
`HistoryGap`. The last sequence of a complete new batch can resume normally.

The optional stream metadata key `\x00changefeed.transaction_floor` holds
one little-endian u64. Absence means untracked. Zero means no certificate.
A positive certificate is accepted only when it equals the actual floor.
Enrollment certifies an untouched floor of 1. Retention updates the key before
rewriting a surviving event's timestamp and only on a tracked database.

An off/on transition on a tracked feed records its new floor in the optional
`\x00changefeed.reactivation_floor` key, also a little-endian u64. It certifies
only a null start and only while it matches the actual floor. Checkpoint and
recovery carry forward the metadata. If an older writer advances the floor
without updating the metadata, the old certificates no longer match. The
event encoding, WAL payloads and C ABI stay the same.
