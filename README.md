# keelhaul

A small replicated log, and a deterministic simulator that spends its time trying to break it.

The simulator runs a cluster against a network that delays, drops, duplicates and partitions messages, crashes and restarts nodes, and checks after every single step whether the cluster has contradicted itself. It uses no goroutines, no sockets and no wall clock — time is an integer the loop advances by hand — so a failure found on seed 2,147 can be replayed exactly, as many times as it takes to understand it.

Written in Go, with no dependencies.

![Hunting for a safety violation](docs/search.svg)

## Does the harness actually work?

That is the only question that matters about a tool like this, and it is the one such tools usually dodge. A fault injector that finds nothing is indistinguishable from a fault injector that is broken.

So the protocol can be compiled wrong on purpose, in six ways, each a mistake that has genuinely been made in real Raft implementations. `keelhaul audit` breaks it each way in turn and checks that the invariants notice:

| injected defect | what it does | caught by | found after | events, shrunk |
|---|---|---|---|---|
| `vote-without-log-check` | grants a vote to a candidate whose log is behind | State Machine Safety | 2 seeds | 124 → **8** |
| `commit-previous-term` | commits an earlier term's entry on replica count alone | State Machine Safety | 6,011 seeds | 329 → **11** |
| `forget-vote` | forgets it already voted this term, so it votes twice | Election Safety | 3 seeds | 113 → **0** |
| `truncate-matching` | truncates the log even where entries already agree | Commit Bound | 8 seeds | 113 → **6** |
| `blind-commit` | adopts the leader's commit index unbounded by its own log | Commit Bound | 1 seed | 107 → **6** |
| `accept-stale-term` | accepts AppendEntries from a superseded term | State Machine Safety | 3 seeds | 113 → **10** |

Six of six, in about twelve seconds. CI runs this on every push, so a change that blinds the checker fails the build rather than quietly making the tool useless.

`commit-previous-term` is the interesting one. It is Figure 8 of the Raft paper — the scenario the paper exists to warn you about — and it took **6,011 seeds across two cluster sizes** to stumble into. Three-node clusters found five of the six defects within eight seeds each and never found that one at all. It needs an entry replicated to some-but-not-all nodes, a leader change, and a second leader holding a conflicting entry at a higher term, and that interleaving is genuinely rare.

## It found a real bug, not just the planted ones

While I was measuring the above, the correct protocol started failing too — at 3, 5 and 7 nodes, on different seeds:

```
VIOLATION on seed 2147
State Machine Safety violated at t=18140:
  index 39 committed as (term 19, "v55") but node 4 now commits (term 14, "v50")
```

A follower was committing entries the leader had never sent it.

The Raft paper says to set `commitIndex = min(leaderCommit, index of last new entry)`. I had bounded it by the follower's **whole log length** instead, which looks equivalent and is not. A follower can be holding stale entries past the end of the batch it was just sent; those entries are not covered by the leader's commit index, and sweeping them in loses data. One line:

```go
lastNew := m.PrevLogIndex + uint64(len(m.Entries))
n.CommitIndex = min64(m.LeaderCommit, lastNew)
```

It was only reachable because the leader batches. An earlier version sent its entire log tail in one message, so a follower that accepted an append was always brought fully up to date and the stale-tail state could not arise. Capping the batch at three entries — which every real implementation does anyway — exposed it immediately, and also made three of the six injected defects reachable for the first time.

The fix is pinned by `TestCommitIndexIsBoundedByTheBatch`.

## Shrinking a failure into something readable

A schedule that triggers a violation has a hundred-odd events in it and perhaps six that matter. `keelhaul shrink` repeatedly removes events and keeps any removal that still fails:

![Reducing a failure to its essentials](docs/shrink.svg)

The best case is better than that. One defect reduces to **no faults at all**:

```
$ keelhaul shrink -nodes 3 -seed 3 -bug forget-vote
seed 3: 113 events over 20000 ms, reduced to 0 events over 440 ms in 0s

  (no faults at all - message timing alone is enough)

  still fails: Election Safety violated at t=440: nodes 1 and 0 both lead term 1
```

113 events across 20 seconds, down to a healthy network and 440 milliseconds. No crashes, no partitions, nothing dropped — a node that forgets it has already voted elects two leaders all on its own.

### Why this works at all

Shrinking is the reason the network draws no randomness from a stream.

The obvious design is one PRNG that everything pulls from in turn. It works until you try to minimise a failure: delete one event and every later draw shifts, so the run you get back is a different run, and the search is chasing a new bug on each attempt.

Here, a message's delay and whether it is dropped are a pure function of the seed and that message's own identity — which nodes, which direction, how many have gone that way before. Remove an unrelated crash and every surviving message behaves exactly as it did. `TestRemovingALaterEventLeavesEarlierHistoryAlone` asserts that property directly.

## What is checked

Four safety properties, after every step:

- **Election Safety** — at most one leader per term.
- **Commit Bound** — a node cannot have committed more than it stores.
- **State Machine Safety** — no two nodes commit different entries at the same index.
- **Log Matching** — if two logs hold an entry with the same index and term, the entries are identical.

State Machine Safety has a subtlety worth spelling out, because getting it wrong gives you a checker that cries wolf constantly and gets switched off. It compares only entries a node has *actually committed*. A lagging node holding a different, uncommitted entry at an index someone else has already committed is completely normal — it just has not been caught up yet. Comparing whole logs would flag that on nearly every run. `TestALaggingNodeIsNotAViolation` holds that line.

## What it does not check

**Liveness.** Every property here is a safety property: nothing bad happens. Nothing checks that anything good does.

That gap is not hypothetical. An early version never reset a follower's election timer when it heard from a healthy leader, so the cluster held elections more or less continuously — around 70 of them in 20 simulated seconds. Every safety property held throughout, the checker was perfectly happy, and the system was useless. I caught it by noticing the election counter, not by any assertion. Fixing it cut elections to 11–36 and raised committed entries by about 20%.

Also absent, deliberately: **membership changes**, **log compaction and snapshots**, **persistence to a real disk** (the log survives a simulated crash because it is kept in memory across one, which is a model of durability rather than the thing itself), and **a real network**. This simulates a protocol; it does not ship one.

## Running it

```
keelhaul run      replay one seed and describe what happened
keelhaul search   run many seeds looking for a safety violation
keelhaul audit    break the protocol on purpose, check the harness notices
keelhaul shrink   reduce a failing seed to the fewest events that still fail
```

```bash
go run ./cmd/keelhaul audit
go run ./cmd/keelhaul search -nodes 5 -seeds 20000
go run ./cmd/keelhaul run -seed 42 -nodes 5 -trace
go run ./cmd/keelhaul shrink -nodes 3 -seed 1 -bug blind-commit
```

Every command is deterministic: the same arguments always produce the same history, on any machine.

## Numbers

| | |
|---|---:|
| Go, no dependencies | 1,643 lines |
| Tests | 34, race-clean |
| Seeds searched with the fixed protocol | 60,000 |
| Simulated cluster time, clean | 333 hours |
| Log indexes committed across that search | 3,283,418 |
| Elections across that search | 1,654,833 |
| Safety violations found in the fixed protocol | 0 |
| Injected defects caught | 6 of 6 |
| Search throughput | ~380 seeds/sec at 5 nodes |

## How it fits together

```
raft/     the protocol: a pure state machine, no I/O and no clock
  log.go      entries, matching, truncation
  raft.go     elections, replication, commit rules, the six injectable defects
sim/      the adversary
  rand.go     derived randomness - the reason shrinking works
  schedule.go the replayable description of a run
  sim.go      the loop: advance time, deliver, tick, check
  invariant.go the four safety properties
  shrink.go   delta debugging over the schedule
  search.go   seed search and the audit
```

`raft` imports nothing but `sort`. It cannot tell it is being simulated, which is what makes the simulation worth anything.

## Credits

- [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf) by Diego Ongaro and John Ousterhout — the protocol, and Figure 8 in particular.
- Deterministic simulation testing as a discipline comes from [FoundationDB](https://www.youtube.com/watch?v=4fFDFbi3toc); [TigerBeetle](https://github.com/tigerbeetle/tigerbeetle) has done a lot to popularise it since.
- [Jepsen](https://jepsen.io/) is the reason anyone expects distributed systems to be tested by breaking them on purpose.

The implementation here is mine; the ideas above are not, and the README says so rather than letting you assume otherwise.

This is the sequel to [keel](https://github.com/isharmamudit/keel), a database that had to survive having its power cut mid-write. That one simulated a hostile disk. This one simulates a hostile network.

## Licence

MIT — see [LICENSE](LICENSE).

---

Day 13 of a 365-day build streak.
