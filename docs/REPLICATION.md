# How replication works

One leader takes every write. Any number of followers, each its own process, hold a full copy
of its keyspace and serve reads. This page is the whole design on one page: how a follower
gets its copy, how it stays current, why the leader does not wait for it, and what a crash
loses.

## The sync, step by step

1. A follower starts with `--replicaof HOST:PORT`. It opens a non-blocking connection to the
   leader on the same event loop that serves its own clients. It resolves the leader's name
   again on every attempt, so it can start before the leader does.
2. It sends `REPLCONF listening-port <its own port>`, so the leader can report it by a port
   an operator recognises, then `PSYNC ? -1`.
3. The leader answers `+FULLRESYNC <replid> <offset>`. The replid is random per leader
   process; the offset is how many stream bytes it has produced so far.
4. In the same step on the one thread, the leader encodes its whole keyspace with the code a
   snapshot save uses and queues `$<length>` and those bytes. No write can land between the
   encode and the first stream byte, so the stream starts exactly where the snapshot ends.
5. The follower reads exactly that many bytes, checks the snapshot's checksum and decodes it.
   A truncated or corrupt snapshot is refused and the follower keeps what it held. A good one
   replaces the follower's keyspace in one step.
6. From then on the follower applies every RESP array the leader sends, in order, through the
   same dispatcher its clients use, and sends `REPLCONF ACK <offset>` once a second.

The leader also writes a `PING` into the stream once a second. That is what lets a follower
tell a dead leader from an idle one: ten seconds with no byte means the link is gone.

## What streams, and why not the client's command

Every command handler already returns two things: the reply for the client and a list of
effects. The effects are what streams. They resolve on the leader everything that depends on
the leader's clock or on a condition:

- `SET k v EX 10` streams as `SET k v` and `PEXPIREAT k <absolute ms>`, so leader and follower
  expire the key at the same instant whatever their clocks say about "ten seconds from now".
- `SET k v NX` streams as a plain `SET`, or as nothing when the condition refused it. The
  follower never re-evaluates `NX` against its own copy.
- An `EXPIRE` whose deadline is already past streams as `DEL`.
- A lookup that finds an expired key queues a `DEL`, which streams ahead of the command that
  found it. The leader's expiry sweep streams its `DEL`s too.

Six commands stream as themselves: `INCR`, `DECR`, `LPUSH`, `RPUSH`, `LPOP` and `RPOP`. The
follower runs them against its own copy. That gives the leader's answer only because the full
sync made the copies identical at one offset and the stream is applied in order on one
thread. So an error reply while applying one of them can only mean the copies have already
parted; the follower logs it.

Replicating the raw command instead would be simpler and wrong: `SET k v NX` re-run on a
follower that briefly lacks `k` writes where the leader did not, and `EXPIRE k 10` re-run a
moment later sets a different deadline.

## Expiry

The leader decides expiry and the follower never does. A follower that deleted expired keys
on its own clock would drift from its leader without anything noticing. So a follower's store
runs in one of two modes the leader never uses:

- serving clients, an expired key reads as absent and stays in memory;
- applying the stream, nothing has expired, so a `PEXPIREAT` whose deadline the follower's
  clock already calls past stores the deadline instead of deleting the key.

The key leaves the follower when the leader's `DEL` arrives. A follower arms no expiry sweep.

## Why asynchronous

The leader answers the client as soon as its own copy changes and puts the effects in each
follower's buffer, without waiting for anyone to apply them. Three reasons:

- **Latency.** A write costs one round trip to the leader, not one plus the slowest follower.
- **The leader never waits.** A follower that is slow, stopped or gone cannot stall a client.
- **One thread.** Every command is atomic because one thread runs them all. A leader that
  waited for acknowledgements would stall every client behind that wait.

The price is the window below.

## What is lost if the leader dies

There is no automatic failover, so a dead leader means writes stop until it is restarted, and
reads continue on the followers from what they hold. Two kinds of acknowledged write are lost
when the leader crashes:

1. **Writes still in flight.** Acknowledged writes still in follower buffers or on the wire
   are gone from every follower they had not reached. On a healthy link this is the gap
   between the leader's `master_repl_offset` and the follower's acknowledged `offset` in
   `INFO replication`.
2. **Writes since the leader's last snapshot.** The restarted leader loads its last snapshot,
   written every `--snapshot-interval` (60 s by default). Every follower then reconnects and
   full-resyncs to that restarted state, so the writes since the snapshot are lost on the
   followers too, although they held them. A leader restarted with no snapshot at all empties
   every follower the same way.

A clean `SIGTERM` stop saves first, so the second loss is a crash loss. Bounding it is the
snapshot interval's job, and a shorter interval costs a save pause more often.

## Slow and dead followers

A follower that stops reading leaves its stream in the leader's memory. The leader caps that
at `--follower-buffer-limit`, 256 MiB by default, counting unsent stream bytes only and
judging after it has tried to send, so the figure is what the kernel refused. Past the cap the
leader drops the follower, and it reconnects and full-resyncs when it can. A follower that
sends no `ACK` for ten seconds is dropped the same way. A follower that dies mid-snapshot is
dropped alone; nothing else on the leader notices.

On the follower side every failure, from a refused connection to a corrupt snapshot, ends the
same way: keep the data, serve it read-only, wait, try again. The wait doubles from 0.1 s to a
2 s cap and resets after a completed sync. The first failure of an outage is logged as a
warning and the rest at debug, with a count every hundred, so a long outage is not a flood.

## Reading INFO

On the leader, `INFO replication` gives `role:master`, `connected_slaves`, one `slaveN` line
per follower and `master_repl_offset`. In a `slaveN` line, `offset` against
`master_repl_offset` is bytes behind, `lag` is seconds since that follower's last `ACK`, and
`state` is `send_bulk` until the follower holds the whole snapshot and has acknowledged past
it, and `online` after. On a follower, `role:slave`, `master_link_status:up` while the stream
flows, and `slave_repl_offset` for how far it has applied.

## What comes next

- **Partial resync.** Keep a backlog of the stream on the leader so a follower that briefly
  lost its link sends its offset and receives only what it missed, instead of the whole
  keyspace again.
- **`WAIT`.** Let a client ask for its write to reach N followers before it is answered,
  which closes the in-flight window for the writes that need it.
- **Failover.** A sentinel process that watches the leader, picks the follower with the
  highest offset and promotes it, with an election so two sentinels cannot promote two.
- **Authentication.** The sync, like everything on this server, has none; a follower port
  belongs on loopback or a trusted network until it does.
