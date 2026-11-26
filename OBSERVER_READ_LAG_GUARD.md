<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
//-->

# Observer read-lag guard

Status: implementation notes for `zookeeper.observer.maxReadLag`.

This document explains, in one place, the design of the Observer read-lag
guard: where the lag measurement comes from, the unit and the epoch rules, the
threading and visibility contracts, the exact error returned on rejection, and
the verification strategy. It intentionally records the options that were
considered and rejected, with the concrete scenario in which each rejected
option misbehaves.

## 1. Where the position comes from

Observers already learn where their learner master is on every heartbeat; the
value was simply not used. The path is:

- `LearnerHandler.ping()` sends a `PING` whose `zxid` is
  `learnerMaster.getLastProposed()`.
- `Observer.processPacket` handles `Leader.PING` by calling `Learner.ping(qp)`,
  which echoes the same `zxid` (together with the session touch table) back to
  the master. The echo must be preserved exactly: the master uses it, and the
  same code path is shared with Followers.
- The locally applied position is
  `ZKDatabase.getDataTreeLastProcessedZxid()`, i.e. the `zxid` of the last
  transaction the Observer has actually applied to its data tree.

The guard therefore needs no new protocol message and no new persistent state.

## 2. What the PING zxid means (and why this is easy to get wrong)

The meaning of the `zxid` in `PING` depends on **who** the learner master is:

- **Leader.** It is `lastProposed`, which already includes proposals that have
  not been committed yet. Concretely, a new leader sets
  `lastProposed = makeZxid(epoch, 0)` early in `Leader.lead()` (counter zero,
  no proposal yet), and advances it for each proposal it accepts.
- **ObserverMaster.** It is the `zxid` of the most recent **committed** packet
  sent to observers (`ObserverMaster.sendPacket` updates it). Before the first
  packet is sent it is `0`.

Any metric must state which of the two it is measuring. The guard treats the
value as "the position the master says it has reached", and the unit is
transactions (§3). The two sources differ in *what* they count (proposed vs
committed) but not in unit, so the same counter arithmetic applies.

## 3. Unit and the epoch rules

Lag is measured in **transactions**:

```
lag = advertisedPosition - locallyAppliedPosition
```

with a negative result clamped to zero. Raw `zxid` subtraction is **wrong**
across epochs, because a zxid is `(epoch << 32) | counter`; subtracting two
zxids from different epochs produces a meaningless number. The epoch must be
handled explicitly, and `ZxidUtils.getEpochFromZxid` /
`ZxidUtils.getCounterFromZxid` are used rather than raw subtraction.

Two epoch rules were considered:

- **A. Count only the new epoch's counter** (chosen). When the advertised
  position is in a newer epoch than the applied position, the Observer has
  already completed synchronization (the DIFF finished before `UPDATODATE`, and
  everything committed in the old epoch is known to have arrived), so the lag
  is taken to be the new epoch's counter value directly. When the advertised
  position is in an *older* epoch than the applied position, the lag is zero.
- **B. Treat any epoch difference as "over the limit".** Rejected. It breaks
  the second worked example below: a quiet cluster that has just rolled into a
  new epoch would have the *entire* read traffic of the Observer rejected even
  though no writes are in flight.

Residual risk of rule A: it can *underestimate* when old-epoch commits have not
yet been applied locally (the applied position still reads as `oldEpoch, x`).
At most one epoch's worth of lag is hidden, and only in the window before the
first new-epoch transaction is applied. This is accepted, because there is no
cheap way to know the size of the missing tail from the information available,
and over-rejecting is the failure mode we explicitly do not want. This residual
is part of the documented limitation.

## 4. Threading and visibility

Three threads are involved:

- **QuorumPeer thread** reads packets from the master and handles `PING`. On
  `PING` it stores the advertised position into `Observer.lastPingZxid` and
  publishes the resulting lag to the `observer_read_lag` summary. The echoed
  `zxid` is exactly the one received, so Follower and master behaviour are
  unchanged.
- **CommitProcessor thread** advances the applied position
  (`DataTree.lastProcessedZxid`), which is already `volatile`.
- **ObserverRequestProcessor thread** makes the admit/reject decision for each
  request.

Rules that keep this correct without locks:

- `lastPingZxid` is `volatile`.
- The advertised position is updated **only** on `PING`. The applied position is
  read **fresh** on every decision. So if the Observer catches up between two
  PINGs, the guard admits reads immediately instead of waiting for the next
  heartbeat.
- `getReadLagTxns()` reads the advertised position **first**, then the applied
  position. Because the applied position only moves forward, a concurrent
  commit landing between the two reads can only shrink the computed lag. That
  yields an *underestimate*, which is the safe direction: a read might be
  admitted while slightly stale, but a read is never rejected on the strength of
  a stale (too-old) applied position.
- When the connection to the master ends, the advertised position is reset to
  `UNKNOWN_ZXID_POSITION` (`-1`) in the `finally` of `observeLeader`. While it
  is unknown, the metric reads `-1` and the guard admits everything. A value
  from a previous connection is **never** carried across a reconnect: the
  Observer must resync and see a fresh `PING` first.

## 5. Guarded and exempt operations

Guarded (these expose the contents of the data tree and can therefore be
silently stale):

`getData`, `exists`, `getChildren`, `getChildren2`, `getAllChildrenNumber`,
`getACL`, `getEphemerals`, `multiRead`.

Not guarded (must keep working so that sessions, watches and writes are not
disrupted): `ping`, `sync`, `setWatches`, `setWatches2`, `addWatch`,
`removeWatches`, `checkWatches`, `whoAmI`, local or global session create/close,
and all write requests.

`Request.isQuorum()` must **not** be used as the "is this a read" test: most of
the exempt operations above also return `false` from it, so it cannot separate
them from the guarded reads. The guard uses an explicit op-code switch.

## 6. Configuration and decision rule

Enabled by a system property, off by default for backward compatibility:

- Name: `zookeeper.observer.maxReadLag`
- Unit: transactions
- `unset` or negative: guard disabled
- `0`: only fully caught-up reads are admitted
- otherwise: reads are rejected when `lag > threshold`; a lag **equal** to the
  threshold is admitted

Default off is deliberate: the guard changes client-visible behaviour and a
mismeasured threshold could turn away healthy traffic. Operators opt in once
they have watched `observer_read_lag` on their deployment.

## 7. What is returned on rejection, and why

The chosen mechanism is reused `KeeperException.Code.THROTTLEDOP` (-127),
sent directly by `ObserverRequestProcessor` before the request reaches the
`CommitProcessor`. The reasoning, and the rejected alternatives:

- **Return `CONNECTIONLOSS` to make the client switch servers — rejected.** It
  does not work with the existing Java client. In `ClientCnxn`, an error code
  in a reply does not force a disconnect or a server switch; `ClientCnxn` only
  reconnects when the *connection* closes, and `REQUESTTIMEOUT` is raised only
  after a synchronous call times out. So `CONNECTIONLOSS` would just surface as
  a spurious error to the application while the client stays pinned to the
  lagging Observer.
- **Add a brand-new error code — rejected.** This is worse than an "unknown
  error" for old clients: `ZooKeeper` callers resolve a reply code with
  `KeeperException.Code.get(int)`, which **throws `IllegalArgumentException`**
  for a code it does not know. A new code would therefore turn a retryable
  rejection into a hard client-side exception. Reusing an existing code avoids
  that.
- **Close the connection so the client migrates with its session — rejected.**
  It also drops every other request queued on the same connection with
  `CONNECTIONLOSS`, and when all Observers are behind the client migrates back
  and forth between them without making progress.

`THROTTLEDOP` is not flagged on the request (`setIsThrottled`), so it does not
touch the throttling statistics (`THROTTLED_OPS`, `RequestThrottler`); it is
only used as the wire error code. The existing `FinalRequestProcessor`
`isThrottled()` path is untouched. The new `observer_read_rejected` counter and
the rate-limited log are the guard's own signals, so limiter metrics and lag
metrics are not mixed. The C client already maps `ZTHROTTLEDOP` to "retry", and
the Java client surfaces it as `ThrottledOpException`.

### Watches

A guarded read (`getData`/`exists`/... with `watch=true`) that is rejected is
dropped **before** it reaches `FinalRequestProcessor`, so the server never
registers a watch for it: `DataTree.containsWatcher` stays `false`. On the
client side `WatchRegistration.register(err)` only registers a watch when
`err == OK` (and, for `exists`, also `NONODE`); `THROTTLEDOP` matches neither,
so the client does not register it either. Server and client agree.

### Accounting

Because the request never reaches `FinalRequestProcessor`, the rejection path
settles the same bookkeeping that processor would have done: it calls
`zks.decInProcess()` and `zks.requestFinished(request)` (the latter releases a
large request's byte quota). Otherwise the outstanding-request accounting would
drift upward under sustained rejection.

## 8. Observability

- `ObserverMXBean` gains `getReadLagTxns()` (the current lag, or `-1` when
  unknown) and `getMaxReadLagTxns()`. `ObserverBean` is registered and
  unregistered around `observeLeader` (existing behaviour), so these are
  available exactly while the Observer is connected to a master.
- `ServerMetrics`: `observer_read_lag` (summary, `DetailLevel.BASIC`, updated on
  each PING) and `observer_read_rejected` (counter), named in the style of
  `OBSERVER_SYNC_TIME`.
- Rejection logging goes through a `RateLogger` (15s interval) and includes
  session id, operation name, lag and threshold. It never logs the request path
  or payload.

## 9. Worked examples (these are the test vectors)

Using `makeZxid(epoch, counter)` and hex formatting:

1. `PING` advertises `0x500000064`; local applied `0x500000040` → lag `36`.
   - threshold `30`: `getData` rejected
   - threshold `36`: admitted (equal is allowed)
   - threshold `40`: admitted
2. No new `PING`; local applied advances to `0x50000005a` → lag
   `0x64 - 0x5a = 10`. With threshold `30` the same read is now admitted,
   without waiting for a new PING.
3. New leader's first `PING` advertises `0x500000000`; local applied
   `0x40000002a` → new epoch, counter `0` → lag `0`; threshold `0` admits.
   Then `PING` advertises `0x500000003` → lag `3` (epoch rule A).
4. ObserverMaster that has not sent anything: `PING` advertises `0` → lag `0`.
   With local applied `0x500000050` and `PING` `0x500000040` → lag `0`.
5. Threshold `30`, lag `36`: `ping`, `sync`, `setWatches` are still handled, and
   closing a local session still completes.

## 10. Limitations (documented on purpose)

- The advertised position is only refreshed on `PING`; between two PINGs the lag
  numerator is a snapshot. This is by design (§4) and is why a caught-up
  Observer is released immediately.
- Epoch rule A can underestimate by up to the unapplied tail of the previous
  epoch (§3).
- The unit is transactions, and for a Leader the advertised position includes
  uncommitted proposals, so the number can read slightly high under load.
- The guard is off by default; operators must enable and tune it.

## 11. Verification

Tests are in `ObserverReadLagTest` and use Mockito rather than a live ensemble:

- `ObserverZooKeeperServer` and `QuorumPeer` are mocked; `Observer.leaderOs` and
  `Observer.bufferedOutput` are replaced with an in-memory stream exactly as
  `LearnerTest` does; `processPacket` is called directly and applied positions
  are set with `ZKDatabase.setlastProcessedZxid`.
- `ObserverRequestProcessor` is exercised by pushing requests through
  `processRequest` from a real worker thread; a `nextProcessor` mock observes
  whether the request was forwarded or dropped, and a connection mock captures
  the `ReplyHeader`.
- Where ordering matters, `Mockito.timeout`/`verify` sequence the dispatch; no
  election or network is started and no `sleep` is used to synchronise.
- Metrics are read via `MetricsUtils.currentServerMetrics()`.

All 14 tests pass, and `LearnerTest`, `FinalRequestProcessorTest` and
`ObserverMasterTest` remain green; checkstyle reports zero violations.
