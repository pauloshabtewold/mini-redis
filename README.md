# mini-redis

A Redis clone in Python: a single-threaded event loop speaking the RESP2 wire protocol
over TCP, with **zero runtime dependencies**. Twenty-six commands, strings and lists, TTL
expiry, snapshot persistence, backpressure, a connection cap, a per-connection rate
limiter, and asynchronous leader-follower replication across separate processes.

Three tags mark where it has been: `v1` closed the single-server build, `v1.5` added the
limiter, and `v1.6` is the repairs and the republications after it, with no new behaviour
among them. Replication came after `v1.6`, reversing this page's earlier decision to leave
it unbuilt; [Replication](#replication) shows it running and says what it does not do.

## Quickstart

Python 3.11+, and `redis-cli` to follow the transcript (`brew install redis`, or
`apt-get install redis-tools`). It is not a runtime dependency; there are none.

```bash
python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/python server.py --port 7000
```

```
$ redis-cli -p 7000 PING
PONG
$ redis-cli -p 7000 SET foo bar
OK
$ redis-cli -p 7000 GET foo
bar
```

The `listening on <host>:<port>` line at startup is what tells you *this* server
answered, and it names the address actually bound. It goes to standard output; every other line goes to
standard error. Wait for it before sending a command. On the default 6379 a real Redis
already there means either `Address already in use` or, worse, a healthy-looking `PONG`
from that server instead.

```bash
.venv/bin/python -m pytest
```

A healthy run ends `4 deselected` — the four crash-consistency tests, which kill a real
server with `SIGKILL` and are selected by `-m manual`. The skip count before it belongs to
the platform: one on macOS, nine on Linux, where the BSD file-flag and ACL facilities this
server uses are absent. `-rs` prints the reason for each.

An installed copy runs as `python -m server`; there is no console script. The modules
install at the top level under generic names, so give it a virtual environment of its own.

```bash
.venv/bin/pip install -e '.[build]'
.venv/bin/python -m build
```

## Benchmark

`redis-benchmark 7.2.7` against this server and against a private `redis-server 7.2.7`,
each on its own port, one Apple M2 on macOS 14.2.1 over loopback, this server under
CPython 3.13.1 at `--snapshot-interval 0 --log-level WARNING`. The reference ran with
`--save "" --appendonly no`. 100,000 requests per test over 50 connections:

```bash
redis-benchmark -h 127.0.0.1 -p <port> -n 100000 -c 50 -P 1 \
  -t ping_mbulk,set,get,incr,lpush,rpush,lpop,rpop,lrange_100,lrange_600
```

Not `-q`: the quiet form prints a rate and p50 and no p99 at all, so the two p99 columns
below cannot come from it. The long form prints both.

| test | this server | redis-server 7.2.7 | % of native | p99 (ms) | ref p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| PING_MBULK | 84,962 | 115,875 | 73.3% | 1.247 | 0.567 |
| SET | 61,805 | 117,786 | 52.5% | 1.887 | 0.455 |
| GET | 74,349 | 106,724 | 69.7% | 1.503 | 0.927 |
| INCR | 69,541 | 116,414 | 59.7% | 1.511 | 0.679 |
| LPUSH | 70,922 | 109,170 | 65.0% | 1.351 | 0.663 |
| RPUSH | 68,166 | 113,250 | 60.2% | 1.503 | 0.487 |
| LPOP | 73,421 | 106,610 | 68.9% | 1.423 | 0.783 |
| RPOP | 77,700 | 116,279 | 66.8% | 1.247 | 0.575 |
| LRANGE_100 | 25,202 | 46,512 | 54.2% | 3.927 | 1.479 |
| LRANGE_600 | 8,382 | 13,240 | 63.3% | 11.359 | 2.743 |

With `-P 16`, sixteen requests in flight per connection:

| test | this server | redis-server 7.2.7 | % of native |
| --- | ---: | ---: | ---: |
| PING_MBULK | 336,700 | 1,428,571 | 23.6% |
| SET | 200,401 | 1,063,830 | 18.8% |
| GET | 253,807 | 1,162,791 | 21.8% |
| INCR | 194,553 | 1,190,476 | 16.3% |
| LPUSH | 204,499 | 980,392 | 20.9% |
| RPUSH | 208,768 | 934,579 | 22.3% |
| LPOP | 249,377 | 840,336 | 29.7% |
| RPOP | 230,415 | 961,538 | 24.0% |
| LRANGE_100 | 41,597 | 88,731 | 46.9% |
| LRANGE_600 | 9,245 | 15,482 | 59.7% |

**Take the `-P 16` figure as what the design costs.** At `-P 1` both servers spend most of
each request waiting on loopback, so that ratio measures the network about as much as the
server. Pipelined, the eight small-reply commands run at 16.3% to 29.7% of native and the
two `LRANGE` tests at 46.9% and 59.7% — that is what a single-threaded Python interpreter
costs per command.

**Each cell is one run, and one run is worth less than it looks.** Re-running moved
individual rates by as much as twenty per cent and some p99 figures by half again. Read a row
as an order of magnitude, not a number to compare against your own hardware.

The table above is the `v1` reading and I did not keep its captures, so what stands behind it
is the reproduction rather than the table: three paired runs at each depth, alternating which
server went first, every capture kept. At `-P 1` the median share came back 57.25% to 57.93%
against the table's own 64.1%, and at `-P 16` 19.2% to 21.61%; the eight small-reply commands
ran 15.8% to 28.5% of native pipelined and the two `LRANGE` tests 51.0% to 61.7%; the lowest
share in any row of any run was 15.78%, so the 8% ship threshold I fixed before measuring was
cleared everywhere with margin. All of it was taken at a load average of 3.89 to 5.83, which
is most of why the shares sit below the table: the one thing these figures are sensitive to is
what else the machine is doing. On p99 the reference is the denominator that moves —
0.279 to 0.527 ms against this server's 1.295 to 1.559 ms on the small commands at `-P 1`,
a ratio of 2.8 to 5.4 times. I did not profile: `py-spy` needs root on macOS, nothing here
runs as root, and the profiling session existed only for a result that missed.

## Four findings

Each came from testing something that looked fine, and none is visible in the code.

**Re-parsing a partial command from its start is quadratic.** The parser was a pure function
over the read buffer, so every fragment that arrived re-walked every argument before it. One
well-formed 4,000-argument command delivered in fragments cost **17.751 s** of parsing, and
each doubling of the argument count took four times as long. Consuming the header and then
each element as it completes brought the same command to **0.019 s**, and doubling now
doubles. Commit `ebefef7` carries the fix and both figures. A later re-run of the commits on
either side of it, one byte per read with 4-byte arguments on CPython 3.13.9, took 15.955 s
and 0.020 s. A command that arrives in one read never paid this cost.

**A length-prefixed format does not make a checksum redundant.** Every length prefix is a
bounds check, so truncation is refused at every offset — but a flipped bit mostly is not.
Sweeping every bit position of a 2,036-byte snapshot of 41 keys, 16,288 positions, and
decoding with the trailer recomputed over the corrupted bytes, which is what no checksum
amounts to: **12,942 of 16,288, 79.4573%, were silently accepted as a snapshot holding
different data.** 3,314 were caught — 2,759 by a length prefix running off the end, 280 by
an unknown type byte, 202 by a duplicate key, 32 by a version, 32 by a magic, 8 by trailing
bytes, 1 by an empty list. The last 32 are the CRC trailer itself, where recomputing
overwrites the flip. With the trailer *verified* instead, every flip is refused:
94,960 positions, 94,960 refusals, over eight fixtures. The accepted share is the payload
byte share, and most of a snapshot is payload: a three-key fixture accepts exactly 50.0000%,
its 51 payload bytes of 102. `HELLOWORLD` came back `HELLOWOVLD`; an expiry of
1700000000000 came back 1699995805696.

**A bare `send()` is not a write path.** Against a copy whose only write path was one
`send()`, a long pipeline of `ECHO`s written before the client read a byte lost a large
share of its replies, a different share every run — one arrived cut in half and almost
every later one was never sent, because `send()` on a full socket raises `BlockingIOError`
and writes nothing, so what is lost is a whole reply. Nothing about it is visible until a
client's burst outruns its own reading, which is what every pipelining client library does.

**`redis-benchmark` drops an unrecognised `-t` name and still exits 0.** On 7.2.7,
`-t nosuchtest` printed one newline and exited 0; the pinned list with `lrange_100` misspelt
ran nine tests and printed a table that looks complete. A missing test is invisible in a
table of results, so neither the exit status nor the line count is a check. I read the
labels: split on `\r` as well as `\n`, discard the `LPUSH (needed to benchmark LRANGE)`
seeding lines, then require each of the ten names to begin a remaining line.

## Limits

This is the long answer to "what does it do under pressure", one flag at a time. Every
figure here was measured on the tree that ships.

| flag | default | what it does |
| --- | --- | --- |
| `--write-buffer-limit` | 32 MiB | closes a connection whose queued replies still exceed it after the kernel has taken what it will; `0` removes it. A divergence: the reference leaves an ordinary client unlimited |
| `--write-buffer-high-water` | 1 MiB | above it a connection stops being read; `0` disables the pause. A non-zero limit must be above it, or neither mark could act, and that pairing is refused |
| `--write-buffer-low-water` | 256 KiB | reading resumes at or below it; with the pause on, `0` means resume only when the queue is empty |
| `--incomplete-command-timeout` | 30 s | closes a connection holding a partly sent command for longer, counted from when the command began; suspended while the connection is paused |
| `--max-value-size` | 64 MiB | refuses one inbound bulk element — the command name and any key included — before a body byte is read |
| `--max-multibulk` | 1,048,576 | refuses a command declaring more elements |
| `--max-connections` | 1024 | closes, with nothing written, a connection arriving while that many are connected. `>=`, so a cap of 50 admits 50 |
| `--rate-limit` | `0` (off) | answers `-ERR rate limit exceeded` to a command once its connection has been permitted that many inside the window, without dispatching it and without closing |
| `--rate-limit-window` | 1 s | the sliding span, on the monotonic clock. The one numeric flag with no reading of `0` |
| `--snapshot-interval` | 60 s | saves to `--snapshot-path` (default `./dump.mrdb`) every interval and on a clean stop; `0` stops the periodic save only |
| `--ignore-snapshot` | off | starts with an empty keyspace without reading `--snapshot-path`, whether or not it is readable, so a good snapshot is discarded as readily as a damaged one. With `--snapshot-interval 0` beside it no save runs at all and the file is left untouched, which is the escape hatch for a snapshot the server will not load |
| `--expiry-sweep-interval` | 100 ms | the active sweep's own floor. Nothing under about 100 ms is reachable: the loop's `select()` timeout is 0.1 s |
| `--shutdown-drain-timeout` | 5 s | bounds the wait for clients on the way out. `0` is the restrictive reading — no read pass — where `0` on the limits above is permissive |
| `--host` | `127.0.0.1` | loopback, because there is no authentication. An empty host is refused; `0.0.0.0` asks for every interface by name |
| `--replicaof` | none (a leader) | `HOST:PORT` makes this server a follower of that leader for the life of the process. A missing port, a port outside 1 to 65535 or an empty host is refused |
| `--follower-buffer-limit` | 256 MiB | drops a follower whose unsent stream exceeds it once the kernel has taken what it will, and the follower full-resyncs; `0` removes it. The snapshot does not count, and followers are exempt from the three write-buffer flags above. Four times `--max-value-size`, so one `SET` at that size cannot trip it on its own. One `RPUSH` or `LPUSH` can: a push streams as sent, a request may carry up to `--max-multibulk` arguments of `--max-value-size` each, and a follower it puts over the limit is dropped and full-resyncs |
| `--log-level` | `INFO` | `INFO` adds a line per connection opened and closed; `DEBUG` a line per dispatched command, never a key or a value |

Every numeric flag but `--port` refuses a negative value at the CLI and again in
`Server.__init__`, and the durations refuse anything above `2**63 - 1`.

**Nothing bounds how much memory a client can use.** No cap on key count, no cap on
keyspace size, no eviction policy. A client with nothing but `SET` can grow the process
until the host runs out. The read buffer is uncapped too: an unterminated command grows it
for as long as a client keeps sending, which `--incomplete-command-timeout` bounds in time
rather than in size.

**A value can be stored and not read back.** `--max-value-size` is 64 MiB and
`--write-buffer-limit` is 32 MiB, and nothing relates the two, so a `SET` of a value whose
reply exceeds the limit is accepted and the `GET` that follows closes the connection — the
client gets as much as the kernel took and then silence, which is indistinguishable from a
crash. The reply is the value plus its `$<length>` line and terminator, so the range begins
at 33,554,420 bytes. A list or a keyspace does worse: `LRANGE 0 -1` and `KEYS` are each one
reply judged whole, and list length is uncapped, so elements far under the cap can be
unreadable at any finite limit. Only `0` reads every one back.

**Whether a slow client is closed depends on the size of its replies, not on whether it is
reading.** The pause stops reading a connection over the high-water mark, but the batch
that crossed the mark is still dispatched whole, and a resume takes up to one `recv()` —
64 KiB — of what piled up. For small replies that product is small: a client asking for a
2 KiB value and draining 64 KiB every 20 ms was never closed over 25 s, where the same
client with the pause off was closed inside a second. For 1 MiB replies the pause postpones
the close rather than preventing it, 4.4 to 5.3 s against 2.7 to 2.8 s. A client that writes
every request before reading any reply — `redis-py`'s `pipeline()` — hangs instead, and
nothing closes it. `--write-buffer-high-water 0` is what lets those complete.

**A clean stop saves, and a crash loses the window between two saves.** On `SIGTERM`, and
on `SIGINT` unless this process inherited that signal ignored, the server saves a snapshot
and then spends up to `--shutdown-drain-timeout` sending the replies already queued. The
interval is counted from when a save finishes, which is the rule `CONFIG GET save`
publishes and the reference's own — a default server answers `59 0`. The save blocks the
one thread that answers commands: 100,000 keys of 16-byte keys and 100-byte values is a
13,300,016-byte payload, 64 to 78 ms to serialize and 83 to 94 ms to read back.

**A stop throws away requests, and says how many.** The drain reads and discards what
arrives while it runs, because a request left unread turns the close into a reset and a
reset discards what the kernel had not yet sent. Its one log line carries two counts of
replies — connections closed while still owed bytes, and connections still owed bytes at
the deadline — and a third figure for requests: every inbound byte the stop threw away
undispatched, counted in five shapes. The line is a warning when a reply was lost and
informational when none was. That word is about replies alone: a stop that discarded
1,588,890 bytes of a pipeline and lost no reply still reads `complete`, and the figure is
what says otherwise.

**A refused command costs a permit and nothing else.** The rate limiter's budget is per
connection, so a client gets a fresh one by reconnecting — one opening connections in
sequence was permitted 98,281 commands per second against a limit of 100. `--max-connections`
bounds how many budgets exist at once, not how often a client may open one. A client
library's handshake spends the budget too: `redis-py` opens with two `CLIENT SETINFO`
commands, which this server answers `unknown command`, so `--rate-limit N` leaves it N − 2.

**Replication has no failover and no partition tolerance.** There is no automatic failover
and no leader election: when the leader dies, the followers keep serving reads of what they
hold and refuse writes until it is back, and promoting one is not possible without a
restart. There is no clustering or sharding; every follower holds the whole keyspace. There
is no partial resync, so every reconnect sends the whole keyspace again. The sync is
unauthenticated, like everything else here, so a follower port belongs on loopback or a
trusted network. There is no chained replication: `PSYNC` to a follower is refused. A leader
takes at most 8 followers and answers the next `PSYNC` with `ERR max number of followers
reached (8)`. Since the sync is unauthenticated, any client that can reach the port can take
a slot, and each follower holds its own copy of the snapshot on the leader until it drains.

**A leader crash loses two kinds of acknowledged write.** Replication is asynchronous, so
the first is the acknowledged writes still in the leader's follower buffers or in flight when it died:
a follower they had not reached never gets them. The second is larger. With no failover the
leader is restarted and loads its last snapshot, written every `--snapshot-interval` (60 s
by default), and every follower then full-resyncs to that restarted state. So the writes
since the leader's last snapshot are lost on the followers too, although they held them, and a leader
restarted with no snapshot empties every follower. A clean `SIGTERM` stop saves first, so
the second loss is a crash loss.

**A follower's own clock decides what it hides.** It never deletes an expired key, but it
answers a read of one as absent by its own clock, so two hosts whose clocks disagree can
disagree for that long about whether a key is still there. The leader's `DEL` settles it.

**A full sync blocks the leader for the length of one snapshot encode.** `PSYNC` encodes the
keyspace on the one thread, the same `persistence.encode` a save runs, so every client waits
the save-encode time measured above: 64 to 78 ms at 100,000 keys of 16-byte keys and
100-byte values. [docs/MEASUREMENTS.md](docs/MEASUREMENTS.md) says how, under "The cost of a
snapshot". A follower also resolves its leader's name with a blocking lookup once per
connect attempt, so a slow resolver pauses that follower's loop.

**Client libraries.** `redis-py` below 8.2 needs `protocol=2`; the default constructor sends
`HELLO 3` and this server answers `NOPROTO`. From 8.2.0 the default constructor connects. `.incr()` and `.decr()` send `INCRBY`/`DECRBY`,
which are not implemented — `execute_command("INCR", k)` reaches it. `pipeline()` defaults
to `transaction=True` and fails on `EXEC`; `pipeline(transaction=False)` works.
`redis-cli` works for ordinary commands and `--pipe`, `-x`, `-r`, `--no-raw`, `--stat` and
`--latency`. The keyspace-walking modes do not work at all: `--scan`, `--bigkeys`,
`--memkeys` and `--hotkeys` each print `SCAN error: ERR unknown command 'SCAN'` and stop.
`--eval` needs `EVAL`. `--rdb` sends `REPLCONF capa eof` and `REPLCONF rdb-only 1`, is
answered `ERR Unrecognized REPLCONF option: rdb-only`, then sends `SYNC`, is answered
`ERR unknown command 'SYNC'`, and exits 1 with no file: followers here speak `PSYNC` only.

## Replication

One leader and up to 8 followers, each its own process. A follower started with
`--replicaof HOST:PORT` copies the leader's whole keyspace, then applies every later write
in the order the leader applied it. It answers reads and refuses writes. Replication is
asynchronous: the leader answers the client first and the followers catch up after.

```
                writes and reads
  clients ------------------------> leader
                                      |  1. +FULLRESYNC <replid> <offset>, then the snapshot
                                      |  2. every later write, in order, and a PING each second
                                      v
                            follower1, follower2 <------ reads ------ clients
                                      |
                                      +--> REPLCONF ACK <offset> each second, back to the leader
```

Three servers on one machine:

```bash
.venv/bin/python server.py --port 7100 --snapshot-path leader.mrdb
.venv/bin/python server.py --port 7101 --snapshot-path follower1.mrdb --replicaof 127.0.0.1:7100
.venv/bin/python server.py --port 7102 --snapshot-path follower2.mrdb --replicaof 127.0.0.1:7100
```

What came back from those three, kept as `info-capture-20261225T114459Z`, with each command
on the line after `>`. The capture set `foo` to `bar` once before either follower started,
so the `GET` reads `bar` whether the full sync or the streamed write put it there. The offsets
show the stream: both followers read `slave_repl_offset:0` just before this `SET`, and its 31
bytes plus two 14-byte `PING`s make the 59 below. The two `INFO` reads came two and a half
seconds after the refused write, so both followers had sent an acknowledgement by then:

  ```
  > redis-cli -p 7100 SET foo bar
  OK
  > redis-cli -p 7101 GET foo
  bar
  > redis-cli -p 7101 SET foo baz
  READONLY You can't write against a read only replica.

  > redis-cli -p 7100 INFO replication
  # Replication
  role:master
  connected_slaves:2
  slave0:ip=127.0.0.1,port=7101,state=online,offset=45,lag=0
  slave1:ip=127.0.0.1,port=7102,state=online,offset=59,lag=0
  master_replid:881bc5f608094e28acd280a15881ab635d03cb70
  master_repl_offset:59

  > redis-cli -p 7101 INFO replication
  # Replication
  role:slave
  master_host:127.0.0.1
  master_port:7100
  master_link_status:up
  master_last_io_seconds_ago:0
  master_sync_in_progress:0
  slave_repl_offset:59
  connected_slaves:0
  master_replid:881bc5f608094e28acd280a15881ab635d03cb70
  master_repl_offset:59
  ```

`INFO replication` uses Redis's field names, so `redis-cli` and `redis-py` read it as they
read a real server's. On the leader, `master_repl_offset` counts every byte of the stream
and each `slaveN` line is one follower: `offset` is the last offset it acknowledged, so
the difference is how many stream bytes it has not yet acknowledged, the leader's `PING`s
included. A follower acknowledges once a second, so that count can be up to a second stale,
and `lag` is seconds since that acknowledgement. `state` reads `send_bulk` while snapshot bytes
for that follower are still queued on the leader, and until the follower acknowledges, at any
offset, after the last of them has left; it reads `online` after. In the transcript `slave0` had applied all 59 bytes,
as its own `slave_repl_offset` shows, but its last acknowledgement named 45: the 14 bytes
between are the leader's once-a-second `PING`, not a write. Read within a second of the
followers linking, the same two lines said `state=online,offset=0,lag=0` while
`master_repl_offset` was 31 (`info-capture-early-20261225T114456Z`). On a follower,
`master_link_status` is `up` while the stream is flowing and `slave_repl_offset` is how far
into it this follower has applied.

What streams is the list of effects each command already returns, never the command the
client sent: `SET k v EX 10` reaches a follower as `SET` and an absolute `PEXPIREAT`, so
both servers expire the key at the same instant, and `NX` and `XX` are decided on the
leader. A follower never expires a key itself. It hides one whose deadline has passed and
removes it when the leader's `DEL` arrives. A follower that loses its link keeps serving
what it held and reconnects with a doubling backoff, and every reconnect is a full resync.
A follower that stops reading is dropped once its unsent stream passes
`--follower-buffer-limit`, and it full-resyncs when it comes back; the leader never waits
for one.

The figures come from one run of `scripts/replication_bench.py`, kept as
`bench-20261225T101902Z`, on one Apple M2 with 8 GB of memory under macOS 14.2.1 and
CPython 3.13.9, over loopback, with the leader, the followers and the client as separate
processes on the same machine. The one-minute load average was 2.52 when the bench started
and 3.42 when it ended. Every value is printed as the capture holds it, unrounded.
[docs/MEASUREMENTS.md](docs/MEASUREMENTS.md) says how each one is taken:

| what (Apple M2, macOS 14.2.1, loopback) | figure | runs |
| --- | --- | --- |
| delay, leader `+OK` for a new key to the first follower `GET` that returns it | median 57833 ns, p99 80500 ns | n=10000 |
| floor: the same follower's `GET` round trip on a key it already holds, same run | median 50750 ns, p99 58125 ns | n=10000 |
| catch-up, follower killed and relaunched until its offset reaches the leader's, 10,000 keys of 32-byte values | 0.072752167 s, of which 72322792 ns to link-up and 429375 ns after it | n=1 |
| the same at 100,000 keys | 0.2054865 s, of which 203421375 ns to link-up and 2065125 ns after it | n=1 |

Most of the delay is the read that observes it. The bench can only see a write arrive by
asking the follower for it, so every delay sample holds at least one `GET` round trip, and
the floor row is that round trip timed on the same connection right after: its median is
most of the delay's. Nothing is subtracted from either. Catch-up is one run per keyspace
size, an observation and not a band. Most of it is the relaunched process itself, since a
follower reports its link up only once the snapshot is installed.

Leader throughput from `redis-benchmark 7.2.7 -n 100000 -c 50 -t set,get` in the same
capture, each cell the lowest to the highest of its runs, with the follower counts taken in
alternating order:

| test (Apple M2, macOS 14.2.1) | 0 followers | 1 follower | 2 followers | runs per cell |
| --- | --- | --- | --- | --- |
| `SET`, `-P 1` | 49358.34 to 50813.01 req/s | 33090.67 to 33444.82 req/s | 29061.32 to 29394.47 req/s | n=3 |
| `SET`, `-P 16` | 177619.89 to 179211.45 req/s | 138121.55 to 138696.25 req/s | 112359.55 to 126262.62 req/s | n=3 |
| `GET`, `-P 1` | 53821.31 to 55035.77 req/s | 53333.33 to 54347.82 req/s | 53050.4 to 56785.91 req/s | n=3 |
| `GET`, `-P 16` | 209205.03 to 210526.31 req/s | 204918.03 to 212314.23 req/s | 205338.81 to 228310.5 req/s | n=3 |

A write costs the leader more with each follower attached: its effects are queued to every
follower, and the followers run on the same cores as the leader and the benchmark. A read
streams nothing and its bands overlap at every follower count. These are a different run
at a different load from the benchmark tables above, so compare rows within this table and
not across the two.

The live proof is `scripts/replication-live-run.sh`: a leader and two followers in their
own containers from `docker-compose.replication.yml`, 20,000 writes while `follower2` is
killed after write 5,000 and started again after write 10,000, every write after the
restart paced so that `follower2` has to full-resync while writes continue, and the three
keyspaces compared by digest at the end. In 1 run on the same Mac under macOS 14.2.1, with
Docker in a colima VM and a cold image cache, kept as `live-cold-20261225T102226Z` and taken
at a load average of 2.16 before and 2.64 after, `follower2`'s link was up by the first check,
at write 10100 and 4.2 s in (the script checks every 100 writes), and the last write went at
130.9 s. All three servers then reported the sha256 digest `06255733b5ef2cd07f02c242935e25d67c8f2fd2f052dc7e5c0749f167bf446e`, a has-TTL count
of 5000 and a `DBSIZE` of 5026. A second run on the cached image,
`live-cold2-20261225T102518Z`, ended with the same digest and counts.

[docs/REPLICATION.md](docs/REPLICATION.md) is the one-page explanation: how a sync runs,
why asynchronous, and exactly what is lost if the leader dies.

## Alternatives I rejected

**Several processes behind `SO_REUSEPORT`** is the obvious way past the GIL and perhaps
twenty lines, and every process would hold its own keyspace — a `SET` on one connection
invisible to a `GET` on another, which is several unrelated servers sharing a port rather
than one faster server. One thread also makes every command atomic by construction.

**`fork()` for the snapshot**, which is what real Redis does and the right answer at scale,
needs a process boundary and a way back, and it interacts badly with a single-threaded
parent's socket state. The alternatives that stay in one process and do not fork tear: a
write landing mid-save produces a file that decodes cleanly into a keyspace that never
existed. So the pause is accepted whole and priced.

**`PSYNC`-style partial resync** would let a reconnecting follower say where it stopped
and receive only what it missed, and needs the leader to keep a backlog of the stream and
match offsets against it. Every reconnect here is a full resync instead: it is the one
path that must exist anyway for a new follower, a reconnect costs one snapshot encode and
transfer, and a backlog is memory a lone leader would pay for nothing.

**Synchronous replication**, where the leader waits for followers before answering, would
close the in-flight window a leader crash loses. On one thread it would also stall every
client behind the slowest follower, so the leader answers first and the loss is stated
under [Limits](#limits).

## Layout

```
server.py       entry point, listener, signals, shutdown drain, connection cap, rate limit, water marks, dispatch
event_loop.py   selectors readiness dispatch (on_readable / on_writable / on_accept)
connection.py   per-connection socket, read/write buffers, lifecycle
resp.py         RESP2 parser and serializer
store.py        keyspace, expiry index, pending-effects queue
persistence.py  versioned snapshot format, atomic save/load
ratelimit.py    per-connection sliding-window rate limiter, off by default
replication.py  the leader's follower set and the follower's link: full sync, stream, ACKs, reconnect
commands/       __init__.py, registry.py, server.py, string.py and list.py; twenty-six commands total
Dockerfile      single-service image: non-root user, snapshot in a volume at /data
tests/          test suite, run in CI against Python 3.11, 3.13 and 3.14
scripts/        check-the-front-page.sh: clones this repository and runs the commands on this page;
                replication_bench.py and replication-live-run.sh: the measurements and the live proof
docker-compose.replication.yml  dev only: the leader and two followers the live proof runs
docs/           DESIGN.md, why each module is shaped this way; MEASUREMENTS.md, how every figure was taken;
                REPLICATION.md, how replication works and what it loses
```

### In a container

```bash
docker build -t mini-redis .
docker run -d --name mini-redis -p 127.0.0.1:7000:6379 -v mini-redis-data:/data mini-redis || exit 1
started=$(docker inspect -f '{{.State.StartedAt}}' mini-redis)
deadline=$(( $(date +%s) + 30 ))
until [ "$(docker inspect -f '{{.State.Running}}' mini-redis)" = true ] &&
      docker logs --since "$started" mini-redis 2>&1 | grep -q 'listening on'; do
  [ "$(docker inspect -f '{{.State.Running}}' mini-redis)" = true ] ||
    { docker logs mini-redis; exit 1; }
  [ "$(date +%s)" -lt "$deadline" ] ||
    { echo 'gave up waiting for listening on'; docker logs mini-redis; exit 1; }
  sleep 0.1
done
redis-cli -p 7000 PING
docker stop mini-redis
```

Every line of that `until` loop is load-bearing, and each is there because the version
without it failed. `docker run -d` returns as soon as the container is created, and a `PING`
sent before the server has bound answers `Error: Server closed the connection`. `--since`
scopes the grep to this run, because `docker logs` is cumulative and an unscoped grep
matches the *previous* run's line the moment you `docker start` a container you had stopped.
`|| exit 1` catches the name conflict when you re-run the block. The `Running` test sits
ahead of the grep, so a match on a stopped container cannot short-circuit it. And the
deadline bounds the loop, because with `--log-driver none` set daemon-wide `docker logs`
cannot read at all.

The `CMD` is in exec form so the server is PID 1 and receives the `SIGTERM` that
`docker stop` sends. **That is not a complete answer.** The handler exists only once
`main()` has installed it, and the interpreter's own startup and imports run before that;
the kernel delivers no signal to a PID 1 that has only its default disposition. A
`docker stop` landing in that window is discarded, the container serves to the end of the
stop timeout, dies on `SIGKILL` with no save, and a write it answered `OK` is gone after a
restart — reproduced on both a 400k-key volume and an empty one. The window is interpreter
startup and does not grow with the keyspace: a median 177 ms from the daemon's `StartedAt`
to the handler being armed, where the handler `run()` installs after the snapshot load
reaches 559 ms on a 400k-key volume. Waiting for `listening on` avoids it.

One container at a time per volume: the snapshot path is fixed by the `CMD`, so two
containers over one volume both answer `OK`, both exit 0, and the first one's acknowledged
write is gone after a restart. A fresh named volume is the mount that always works — a
volume takes its ownership from the image's `/data` only when it is empty at first mount, so
one another image populated first is refused with `error: cannot write snapshot
/data/dump.mrdb: /data is not writable`. Exit 137 has two causes here: the stop timeout, and
the OOM killer when `--memory` is too small for the snapshot, which leaves an empty log.
`docker inspect -f '{{.State.OOMKilled}}'` tells them apart.

---

[Design notes](docs/DESIGN.md) cover why each module is shaped the way it is and every
deliberate difference from real Redis. [How the figures were taken](docs/MEASUREMENTS.md)
is the method behind every figure in both files -- what to run, what the reading depends on,
and what a second one should be expected to agree with, including what it names as published
without a first reading I can hand anyone. The observations themselves, and the log of every
defect that escaped a gate, are kept outside this repository.
