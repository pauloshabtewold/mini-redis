# How replication works

One leader takes every write. Up to 8 followers, each its own process, hold a full copy of its
keyspace and serve reads.

## The sync, step by step

1. A follower started with `--replicaof HOST:PORT` connects to the leader from its own event
   loop and sends `REPLCONF listening-port <port>`, then `PSYNC ? -1`.
2. The leader answers `+FULLRESYNC <replid> <offset>`: a random id for this leader process and
   the number of stream bytes produced so far.
3. In the same step on its one thread, the leader encodes the whole keyspace with the code a
   snapshot save uses and sends `$<length>` and those bytes. No write can land in between, so
   the stream starts exactly where the snapshot ends.
4. The follower checks the snapshot's checksum, decodes it and swaps it in whole. A corrupt or
   truncated one is refused and the old data kept.
5. From then on the follower applies every command the leader streams, in order, through its
   own dispatcher, and sends `REPLCONF ACK <offset>` once a second. The leader writes a `PING`
   into the stream once a second, so ten seconds of silence means the link is dead.

What streams is each command's effects, not the client's command. `SET k v EX 10` streams as
`SET k v` and an absolute `PEXPIREAT`, so both copies expire at the same instant. `NX` and `XX`
are decided on the leader. Re-running the raw command on a follower would be wrong: `SET k v
NX` could write where the leader did not, and `EXPIRE k 10` a moment later sets a different
deadline. `INCR`, `DECR` and the four list pushes and pops are the ones that stream unresolved
and re-read the follower's own copy, which is safe because the copies are identical at the sync
offset and applied in the same order.

Expiry is the leader's decision alone. A follower hides an expired key from its clients but
never deletes it; the key leaves when the leader's `DEL` arrives.

## Why asynchronous

The leader changes its own copy, answers the client, and queues the effects for each follower
without waiting for any of them:

- **Latency.** A write costs one round trip to the leader, not one plus the slowest follower.
- **The leader never waits.** A follower that is slow, stopped or gone cannot stall a client.
- **One thread.** Every command is atomic because one thread runs them all, so waiting for an
  acknowledgement would stall every client behind it.

The price is the loss below.

## What it does not do

There is no automatic failover and no leader election, no clustering or sharding (every
follower holds the whole keyspace), and no partial resync, so every reconnect copies the whole
keyspace again. The sync is unauthenticated, so a follower port belongs on loopback or a trusted
network. A leader takes at most 8 followers and answers the next `PSYNC` with `ERR max number
of followers reached (8)`. When the leader dies, writes stop until it is restarted and the
followers keep serving reads of what they hold.

## What is lost if the leader dies

Two kinds of acknowledged write are lost when the leader crashes:

1. **Writes still in flight.** Acknowledged writes still in the leader's follower buffers or on
   the wire are gone from every follower they had not reached. On a healthy link this is at
   most the gap between the leader's `master_repl_offset` and the follower's acknowledged
   `offset` in `INFO replication`, a gap that also counts `PING` bytes.
2. **Writes since the leader's last snapshot.** The restarted leader loads its last snapshot,
   written every `--snapshot-interval` (60 s by default). Every follower then full-resyncs to
   that restarted state, so it loses those writes too, although it held them. A leader
   restarted with no snapshot empties every follower.

A clean `SIGTERM` stop saves first, so the second loss is a crash loss. A shorter snapshot
interval narrows it and costs a save pause more often.

A follower that stops reading is dropped once its unsent stream passes
`--follower-buffer-limit` (256 MiB by default), and one that sends no `ACK` for ten seconds is
dropped too, or for a minute while it has not yet acknowledged its snapshot, since a follower
cannot send one while it loads. Either reconnects with a doubling backoff and full-resyncs; the
leader never waits.

## What I would build next

- **Partial resync.** A backlog of the stream on the leader, so a follower that briefly lost
  its link sends its offset and receives only what it missed.
- **`WAIT`.** A client asks for its write to reach N followers before it is answered, which
  closes the in-flight window for the writes that need it.
- **Failover.** A sentinel that watches the leader and promotes the follower with the highest
  offset, with an election so two sentinels cannot promote two.
- **Authentication** on the sync, which today has none.
