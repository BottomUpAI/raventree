# What is promised, what makes it true, and what shows it

Every promise in [PROTOCOL.md](../PROTOCOL.md) ("What the store promises") has an entry in `crates/store/tests/promises.rs`: the promise in words, the type, constraint or function that makes it true, a check that passes on the real store, and one or more **breaks**. A break edits the store's SQL in the test (takes out the trigger, drops a condition, turns a `stable` function `volatile`) and the check must then fail. A promise whose check still passes when it is broken is a promise resting on hope, and the test fails.

`every_promise_in_the_protocol_has_a_check` reads PROTOCOL.md's list and fails if an item has neither an entry nor a line in `NOT_YET`. So a promise cannot be added to the document without something that makes it true.

Run it: `cargo test -p raventree-store --test promises -- --nocapture` (it prints a `broken:` line for each break it caught).

| Promise | Made true by | Shown failing by breaking |
|---|---|---|
| 1. An accepted task survives a crash | Postgres's log, with `Store::connect` refusing a database whose `fsync`, `synchronous_commit` or `full_page_writes` would lose it; the soak test kills Postgres with SIGKILL | nothing in SQL can break this. It rests on Postgres and the disk doing what they say; the refusal of weak settings is tested, a lying disk is not |
| 2. A task leaves only with a record of what became of it | deferred constraint triggers `task_out`, `history_in`, `task_in` | each trigger removed |
| 3. Every task ends exactly once | primary key of `history`; `finished_in_time`, `expired_when_due` | finishing after the end; expiring before it; a second finish not recognized |
| 4. An answer from an ended lease is refused | attempt, lease and end compared in `finish`; `renew` only renews a running lease | each comparison removed |
| 5. A lease never outlasts its task | `least(…, expires_at)` in claim and renew | each removed |
| 6. An expiry notice is a task; a dead letter never expires | `expire` and `history_in`; the `lifetime` check | dead letters expiring; a notice sent to the wrong address |
| 7. A person is told of a dead letter | **nothing. Not yet true** | listed in `NOT_YET` |
| Addresses: knowing one lets you send, not read | `_auth` | `_auth` always true |
| Receipts: only the sender can look up or recall | `receipt_hash = sha256(receipt)` | each of the three checks removed |
| Claim: never before the start, never after the end | `visible_at`, `expires_at > now()` | each removed |
| A task lives more than zero and at most an hour | the `lifetime` check | check removed |
| Sending the same task again is answered the same way | `request_hash` (which ignores the `existing` field) | a repeat refused; a different task taken for a repeat |
| A send that asks for what exists is never told what it says | `_existing`; `SendResult::Exists` has no data | the data added |
| Sends and finishes commit in parallel | no `NOTIFY`, no advisory lock, no trigger on the task tables beyond the rules | a notifying trigger (measured: 32 clients, 385 sends a second became 26) |
| Peek, ready and recall change nothing | `stable` functions | a write inside a `stable` function; the same with `volatile` |

## What rests on something else

- **Durability** rests on Postgres and the disk. The store refuses to start on a database with `fsync`, `synchronous_commit` or `full_page_writes` off (`Store::connect_allowing_weak_durability` is for benchmarks and says so). It cannot know that a disk lied about a flush.
- **One clock.** Every time in the store is Postgres's `now()`. A clock that steps back is tested (everything becomes late and nothing early; no task is lost or held twice); a clock that steps forward expires tasks early. Neither is prevented.
- **Side effects happen at least once.** A worker that dies after acting and before finishing has its task given to another.
- **A claim is not safe to repeat.** Claim short, save, then renew.
- **Nobody is told of a dead letter.** Until a watcher exists (see the seventh item of PROTOCOL's list), what Raventree delivers is a notice at an address; a person has to look.
