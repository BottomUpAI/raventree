# The first build

What exists, what the first test shows, and what it does not. [PROTOCOL.md](../PROTOCOL.md) stays the specification; where it was silent, the choices below were made and are open to change.

## How the six operations work

Each operation is one SQL function (`crates/store/src/schema.sql`) that takes one JSON request and returns one JSON answer shaped like the enums in `crates/types`. One call is one transaction. The rules that must hold are constraints and deferred triggers, so a bug in a function becomes a refused transaction instead of a wrong state:

- an id is live or ended, never both; a task can leave the table only if history has it at commit; every expiry has its notice (deferred triggers);
- a task is never finished once it is due to expire, and never expired before it is (checks on history);
- a live task can change only its attempt and its lease (trigger); history cannot be edited (trigger);
- a task lives more than zero and at most one hour after its start (check).

**Send** is by an id the sender chooses, with a *receipt* the sender chooses (only its hash is stored). Sending the same request again is answered `already_accepted`, even after the task has ended, so a sender who lost the answer repeats the send unchanged. Looking up by the receipt is the other way to find out.

**Claim** takes one waiting task whose start has come, with `FOR UPDATE SKIP LOCKED` for the one statement that sets `attempt + 1` and `leased_until`. No transaction stays open while work is done. A generated column `visible_at = coalesce(leased_until, not_before)` says when a task can next be claimed, so one index serves both delay and lease and the two cannot drift apart.

**Renew** extends the lease of the current attempt, never shortens it. **Finish** is refused unless the attempt is current, its lease has not ended and the task has not reached its expiry; it writes history and sends any follow-ups in the same transaction (a bad follow-up refuses the whole Finish). The same attempt answering twice gets `already_finished`.

**Expire** (run by every copy of the service, a batch at a time with `SKIP LOCKED`) moves each due task to history and sends its notice to the expiry address in one transaction. A notice that expires becomes a dead letter, which never expires.

## Leases: what was taken, and what was not

Read before designing: [Absurd](https://github.com/earendil-works/absurd) (docs and `sql/absurd.sql`) and [pgmq](https://github.com/pgmq/pgmq) (function docs and `pgmq.sql`). No code was copied.

Taken from Absurd: the lease is a timestamp on the row, chosen by the claimer; each claim is a new attempt, and every later write names the attempt it belongs to; claiming uses `FOR UPDATE SKIP LOCKED`. Taken from pgmq: one timestamp column answers "when may this be read next" for both delay and lease; the reader count is the attempt count; an archive table for what has ended.

Done differently: an answer from an ended lease is refused by the clock at once, not "until someone processes the timeout" (Absurd) and not at all (pgmq deletes by id with no check of who holds the message). Expiry is independent of leases, and a missed lease is not a failure: it only makes the task claimable again. Ending a task is always written to history by constraint, not by convention.

## The first test

`raventree-soak run` sends 10,000 empty tasks (some with a later start, up to 20 seconds) through three copies of the service while workers die, stall and answer twice, and while the collector (the process that receives expiry notices), a service and Postgres are killed with SIGKILL, each more than once. The test keeps its own ledger of what it sent and was told was accepted. It passes only if:

- sent = finished + expired, with the ledger's own numbers (follow-ups sent by finishing workers are counted as sent);
- every expiry has exactly one notice, and none arrived before the task was due;
- nothing was handed out before its start, or while a lease it had given was still running, or after its finish was accepted;
- no task ended twice, and no answer from an ended lease or an old attempt was accepted;
- the store's history, read only at the end, agrees with the ledger.

A send whose answer was lost: the sender repeats the same send (the answer is `already_accepted` if the first got through) or looks up with its receipt. The test does both, for about one send in eight.

`raventree-soak mutants` runs the same test against stores broken on purpose (`crates/soak/src/mutants.rs`), each with the database's constraints in place and with them removed, to show that the test and the constraints are separate locks that each hold.

## What is not shown

- Only one machine, one Postgres, plain HTTP on a loopback interface.
- The store tells nobody of a dead letter: it waits at the reserved address until someone collects it. The outside watcher the protocol assumes is `raventree-watch` (added after this first build): it is not part of the store, and it tells a person only while it runs.
- No history trimming, no rate limits, no TLS; schema changes are numbered steps applied by hand or by `raventree_store::upgrade`, with no automatic migration on start.
