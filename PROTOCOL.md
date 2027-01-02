# The Raventree protocol, draft 1

Raventree is poste restante for agents: every task is collected and finished, or it expires and leaves a notice at an address the sender names. Agents can't guarantee correctness, so anything that must be right is guaranteed by Rust, by Postgres or by this protocol.

## What belongs here

A task is a handoff: something passed between agents that don't share memory, where the sender doesn't wait. It is where they coordinate, not a list of things one of them means to do.

Ask whether anyone other than the one doing the work needs to know about it, or needs to notice if it never happens. If not, it isn't a task. The steps inside one piece of work are ordinary code in one program, however many there are: every task costs three durable writes, and a step nobody else can act on gains nothing from them.

A later run of the same agent counts as someone else, because it remembers nothing of this one. "Wake up tomorrow and check" is a handoff.

## A task

| Field | Meaning | Worker sees it |
| --- | --- | --- |
| `id` | UUID. Also the idempotency key for anything the worker does. | yes |
| `address` | UUID of who may collect it. Knowing an address lets you send to it, not read from it. | yes |
| `not_before` | The earliest moment it can be claimed. Defaults to now; may be decades ahead. | yes |
| `expires_at` | Required, at most one hour after `not_before`, by the store's clock. | yes |
| `expiry_address` | Who is told if it expires. Required. | no |
| `data` | JSON, at most 64 KB. Large things go by reference; secret fields are encrypted by the sender. | yes |

The store also keeps two fields of its own: `leased_until` and `attempt`.

## Six operations

1. **Send.** Refused loudly if a field is missing, the expiry is too far ahead, or the address is unknown.
2. **Claim.** Hands one waiting task to one worker, for a limited time (never past the task's own `expires_at`), and never before its start time.
3. **Renew.** The worker's harness says it is still alive. A renewal never shortens a lease and never takes it past the task's `expires_at`. A missed renewal frees the task, and the attempt number goes up.
4. **Finish.** Records what became of the task and sends any follow-up tasks, all in one transaction.
5. **Expire.** Done by the store alone. The task moves to history and a notice goes to its expiry address, in one transaction.
6. **Look up.** Tells a sender what became of a task it sent: scheduled, waiting, claimed, finished (with its result) or expired.

## Four more, added after the first build

These came from the first real user, a work queue, and each is a numbered schema step (`crates/store/src/steps/`, with an undo). None changes the meaning of the six above. Recall is the one that lets the sender, who holds the receipt, act on an expiry notice that came to it.

7. **Send, asking for what exists.** A send may carry `"existing": "return"`. If its id is already used by a *different* request, it is not refused as `id_taken`: the answer is `exists`, with where that task is now (scheduled, waiting, claimed, finished, expired), whether the sender holds its receipt, and its start and end. Never its data or result. The same request again is still `already_accepted`. A follow-up sent by Finish may not ask: the types refuse it, and a raw call that tries is refused as a failed follow-up, with no reason named. A task that has no end is not described, so a send for the id of a dead letter or, since step 8, of an expiry notice is refused as `id_taken` whatever it asks.
8. **Peek.** The live tasks at an address, oldest start first, with their data and state, changing nothing: no claim, no lease, no attempt. It takes the address's secret, as Claim does.
9. **Ready and wait.** How many tasks an address can claim now, and when the next one can (a start that has not come, or a lease that ends before its task does). The service can hold the answer back for up to 30 seconds until something is claimable. A send, a follow-up or an expiry that passed through the service wakes its waiters at once; a task that came in any other way (another copy of the service) is seen within a second, because a waiter asks again at least that often; and a start time falling due wakes it on the store's clock. The answer is a hint to claim, not a promise: Claim decides. There is deliberately no `NOTIFY` from the database: a transaction that notifies takes a lock on the whole database at commit and holds it until the commit is on disk, so sends would commit one at a time (measured with 32 clients: 385 a second became 26).

10. **Recall.** The holder of a task's receipt can read the task back, whatever became of it: its data, its state, how many claims it had, what it was finished with, or the id of its notice. Look up says what became of a task; recall says what it was. Without it, the one who is told of an expiry holds an id, the address and a count of attempts, and nothing else. (A notice goes to the expiry address the sender named; that party has no receipt, so it reads only the notice.)

11. **Notices that do not lapse, and say so when nobody reads them.** (Step 8.) An expiry notice has no end (`expires_at` is infinity, as for a dead letter), so the hour a reader may be away is not a limit: a notice waits at its address until someone finishes it, and a lease on it is as long as the reader asks. Notices that were live with an end when the step was applied lose it. What the hour used to do, it still does, without ending anything: when a notice has waited an hour since it was made (finished by nobody, whether read or not), `expire` makes **one** dead letter for it, in the shape a lapsed notice's letter had (`expired` is the notice, `address` where it waits, `attempts` how often it was handed out) and three fields more that name what the notice was about (`task`, `task_address`, `task_attempts`). The notice stays. The table `raventree.notice_alarm` keeps which notices were made into a letter, so that there is one letter for a notice however often, or by however many services, expiry runs. Undoing the step makes new notices mortal again; the ones already made stay as they are, and are no longer looked at.

## Delays and dependencies

The base knows about start times and nothing about dependencies. Waiting for other tasks is an ordinary task that looks and decides:

1. Send A, B and C now. Send D to start in five minutes, with a counter.
2. D looks up A, B and C. If all succeeded, it finishes and sends E.
3. If any failed or expired, it finishes and reports failure to the caller at once.
4. If any is still running and the counter is above 0, it finishes and sends itself again, five minutes later, with the counter one lower.
5. If the counter is 0, it finishes and reports failure to the caller.

Each of these is one Finish, so D can't vanish between looking and acting. D can't wait forever either, because A, B and C must each end.

Work longer than an hour is the same pattern: one task starts it, and others check on it.

## What the store promises

1. An accepted task survives a crash of the store, the worker or the sender.
2. A task leaves the table only in a transaction that records what became of it.
3. Every task ends exactly once: finished or expired.
4. An answer from a lease that has ended is refused.
5. **A lease never outlasts its task.** The `leased_until` that claim and renew return is the earlier of the lease asked for and the task's `expires_at`. A worker may rely on it: the time it is given is the time it really has, and when it runs out because the task ended, the task is expired, not put back in the queue. (A dead letter has no end, so its lease is as asked.)
6. **An expiry notice is itself a task, and it never expires.** It waits at its address until someone finishes it, however long that takes: a reader that is away for a day makes the notice late, never lost. If it is still not finished after an hour, a dead letter says so once (see step 8 above); the notice stays. (Before step 8 a notice lived an hour like any task and, unread, became a dead letter that named only the notice, and nothing would bring back what it was about.)
7. **A person is told of a dead letter, and of expiry that has stopped, by the watcher and only while it runs.** Nothing in the store does this: a dead letter is a row that waits at its address (`…dead`) until someone issues that address a secret and looks. `raventree-watch` is that someone (`crates/watch`): every minute it sends a task meant to expire and raises an alarm if its notice does not come back, and raises one for any dead letter that still exists. A notice that waits unfinished for an hour (read or not: the letter says it was not finished) gets a dead letter beside it, made by the store (step 8; the notice itself stays where it is, claimable), so the watcher tells of a stopped reader through that. It is a separate program: if it is not running, or its alarm command goes nowhere, no one is told.

## What it does not promise

- That a claim is safe to repeat. If a claim's answer is lost, the task is held by a worker that never saw it until the lease runs out. Claim for a few seconds, save, then renew.
- That an expiry notice says more than which task expired. It carries the task's id, its address and the number of attempts; the sender reads the task back with Recall.
- That a renew or finish answered `Late` says why. The lease ended, another attempt holds the task, or the task is over: ask Look up afterwards.
- That work runs only once. A worker can die after acting and before finishing, so side effects must be idempotent.
- That work was done well. A sender who cares gives the worker a verifier's address instead of its own.
- That tasks arrive in order.

## What it assumes

- One Postgres, whose clock is the only clock.
- Workers crash, stall, lie and answer twice.
- A simple watcher runs somewhere else (`raventree-watch`). Each minute it sends a task meant to expire, and raises an alarm if the notice doesn't come back.

## Left to extensions

Success and failure addresses, dependencies, repeating schedules, time zones, verification, retries and backoff, task sizes and the lease times they map to, nested encryption, and the thunk harness.

## The first test

Send 10,000 empty tasks. Give some a later start. Kill the collector and Postgres partway through. Pass only if tasks sent equals tasks finished plus tasks expired, every expiry has its notice, and none was handed out early.

## Outside this protocol

- **Asking a person something.** The protocol has only actions: open a ticket, send a message, leave a note, and schedule a task that checks for a result later.
- **Versions.** A thunk's version names its contract, not its code. That belongs to the harness.
