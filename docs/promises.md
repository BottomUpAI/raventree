# What is promised, what makes it true, and what shows it

Every promise in [PROTOCOL.md](../PROTOCOL.md) ("What the store promises") has an entry in `crates/store/tests/promises.rs`: the promise in words, the type, constraint or function that makes it true, a check that passes on the real store, and one or more **breaks**. A break edits the store's SQL in the test (takes out the trigger, drops a condition, turns a `stable` function `volatile`) and the check must then fail. A promise whose check still passes when it is broken is a promise resting on hope, and the test fails.

`every_promise_in_the_protocol_has_a_check` reads PROTOCOL.md's list and fails if an item has no entry, no line in `NOT_YET` (promises made and not yet true) and no line in `OUTSIDE` (made true by a test elsewhere, whose file is read to find it). So a promise cannot be added to the document without something that makes it true.

Run it: `cargo test -p raventree-store --test promises -- --nocapture` (it prints a `broken:` line for each break it caught).

| Promise | Made true by | Shown failing by breaking |
|---|---|---|
| 1. An accepted task survives a crash | Postgres's log, with `Store::connect` refusing a database whose `fsync`, `synchronous_commit` or `full_page_writes` would lose it; the soak test kills Postgres with SIGKILL | nothing in SQL can break this. It rests on Postgres and the disk doing what they say; the refusal of weak settings is tested, a lying disk is not |
| 2. A task leaves only with a record of what became of it | deferred constraint triggers `task_out`, `history_in`, `task_in` | each trigger removed |
| 3. Every task ends exactly once | primary key of `history`; `finished_in_time`, `expired_when_due` | finishing after the end; expiring before it; a second finish not recognized |
| 4. An answer from an ended lease is refused | attempt, lease and end compared in `finish`; `renew` only renews a running lease | each comparison removed |
| 5. A lease never outlasts its task | `least(…, expires_at)` in claim and renew | each removed |
| 6. An expiry notice is a task, and it never expires; one not finished in an hour makes one dead letter, once | `expire` (step 8) and `history_in`; the `lifetime` check lets a notice have no end; `notice_alarm` (one row per notice) | a notice given an hour; a notice sent to the wrong address; no alarm; an alarm before the hour; an alarm twice |
| 7. A person is told of a dead letter, and of expiry that has stopped | `raventree-watch` (`crates/watch`), a separate program that must be running, with an alarm command that goes somewhere | `crates/watch/tests/watch.rs`: a store where nothing expires tasks (the canary does not come back), a dead letter, a wrong secret. Not shown: that the alarm command reaches a person |
| Addresses: knowing one lets you send, not read | `_auth` | `_auth` always true |
| Receipts: only the sender can look up or recall | `receipt_hash = sha256(receipt)` | each receipt comparison in `lookup` and `recall` removed |
| Claim: never before the start, never after the end | `visible_at`, `expires_at > now()` | each removed |
| A task lives more than zero and at most an hour | the `lifetime` check | check removed |
| Sending the same task again is answered the same way, with or without `existing` | `request_hash`; the step-4 wrapper takes `existing` out before hashing; `Store::send` does not send `existing` to a database that lacks step 4 | a repeat refused; a different task taken for a repeat; `existing` left in the hash |
| A send that asks for what exists is never told what it says | `_existing`; `SendResult::Exists` has no data | the data added |
| Sends and finishes commit in parallel | no `NOTIFY`, no advisory lock, no trigger on the task tables beyond the rules | a notifying trigger (measured: 32 clients, 385 sends a second became 26) |
| Peek, ready and recall change nothing | `stable` functions | for `peek`: a write inside a `stable` function; the same with `volatile`. `ready` and `recall` are `stable` too and their check calls them, but no break is made of them |

## What rests on something else

- **Attempt numbers rest on the types.** `finish` in SQL compares the attempt and the lease, but a task that was never claimed has no lease, so a raw call with attempt 0 could finish it (found by review; not changed, because step 1's `finish` is installed and the service cannot send it: `Attempt` is at least 1). The one door is the service.
- **A send that asks for what exists is told the state and times of any task whose id it knows** (never its data or result), receipt or no. Ids are not secret: a worker sees them and every expiry notice carries one. Lookup and recall are the receipt-gated reads.
- **Durability is looked at again every ten seconds** by a running service (a reload can change it under open connections); a service that finds it weak stops with exit 2. Between the reload and the look, sends may be acknowledged without the disk.
- **Recall cannot tell a finish with a JSON `null` result from no result.** Lookup keeps it.

- **Durability** rests on Postgres and the disk. The store refuses to start on a database with `fsync`, `synchronous_commit` or `full_page_writes` off (`Store::connect_allowing_weak_durability` is for benchmarks and says so). It cannot know that a disk lied about a flush.
- **One clock.** Every time in the store is Postgres's `now()`. A clock that steps back is tested (everything becomes late and nothing early; no task is lost or held twice); a clock that steps forward expires tasks early. Neither is prevented.
- **Side effects happen at least once.** A worker that dies after acting and before finishing has its task given to another.
- **A claim is not safe to repeat.** Claim short, save, then renew.
- **Nobody is told of a dead letter unless `raventree-watch` is running.** Someone has to run it, issue the dead-letter address a secret, and give it an alarm command that reaches a person. It watches from one place: if its own machine is down it says nothing.
