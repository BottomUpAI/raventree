# Raventree

Poste restante for agents: a small, durable task store on Postgres. Every task is collected and finished, or it expires and leaves a notice at an address you choose. (What tells a person about a notice nobody collects is `raventree-watch`, a separate program you run: see [docs/promises.md](docs/promises.md).)

**Status: a first build.** The store, the six operations, a small service and a client exist and have been tested hard, once, on one machine (see below). They are not ready for production. Start with [PROTOCOL.md](PROTOCOL.md), which is the specification.

Software agents hand work to one another, and the work gets lost: a worker dies, a note goes to a queue nobody reads, a job says it succeeded and didn't. Raventree makes one narrow promise about that. A task leaves the store only in a transaction that records what became of it, and a task nobody finishes expires and leaves a notice at the address its sender named (`raventree-watch` is what makes a person look, while it runs).

It is not a workflow language, an event stream or an agent framework. Those can be built on top.

The name is a castle in George R. R. Martin's *A Song of Ice and Fire*, where hundreds of ravens come back to roost every night. This project has no connection with the books or their publishers.

Raventree is designed by a person and an AI together, and written by AI agents, at [Bottom-Up Labs](https://bottomuplabs.ai).

## What is here

| Crate | What it is |
| --- | --- |
| `crates/types` | The task, addresses, times, outcomes and errors. Newtypes with private fields; every limit is checked in the one constructor. The crate should stop changing after a few commits. |
| `crates/store` | The Postgres schema (`schema.sql`) and the six operations, each one function and so one transaction. Rules are constraints and deferred triggers, not comments. |
| `crates/service` | The one process that touches the database. Stateless: run as many copies as you like; each also expires due tasks. Plain HTTP, JSON. |
| `crates/client` | A client in a few lines of HTTP/1.1; fails over between copies of the service. |
| `crates/watch` | `raventree-watch`: the outside watcher. Each minute it sends a task meant to expire and raises an alarm if the notice does not come back, and raises one for any dead letter. Run it somewhere other than the service. |
| `crates/soak` | The first test of PROTOCOL.md, the same test run against deliberately broken stores, and a benchmark. |

## Try it

You need Rust (stable) and a Postgres you may create databases in. `scripts/pg-local.sh` starts a throwaway one from local binaries.

### Your first task (about ten minutes)

```sh
cargo build --workspace
PG="host=127.0.0.1 port=5432 user=postgres password=..."         # a role that may create databases
psql "$PG dbname=postgres" -c 'create database raventree'
DB="$PG dbname=raventree"                                        # the service needs a dbname; the tests do not
target/debug/raventree-service --db "$DB" --install-or-upgrade   # prints: schema steps applied: [1, 2, ..., 7]
echo "$(head -c 24 /dev/urandom | base64)" > admin-token        # the operator's token: a worker never has it
target/debug/raventree-service --listen 127.0.0.1:8480 --db "$DB" --admin-token-file admin-token &
cargo run -p raventree-client --example first_task -- 127.0.0.1:8480 admin-token
```

The example (`crates/client/examples/first_task.rs`, read it first) makes two addresses, sends a task that starts in two seconds, waits for it, claims it for five seconds, renews, finishes, reads it back, then lets a task expire and collects the notice. It takes about six seconds. `raventree-service --help` lists every flag; `--issue` makes an address and its secret without the service running.

Three things the example does that you should copy:

- **Claim short, save, then renew.** A claim is not safe to repeat blindly: if its answer is lost, the task stays with a claim you never saw until its lease runs out. Ask for a few seconds, keep the answer, then renew.
- **Choose the task's id yourself** and send it again until you get an answer. A repeat is answered `already_accepted`.
- **Make side effects safe to repeat.** A worker that dies after acting and before finishing will have its task given to another.

A `late` answer does not say why (the lease ended, another attempt holds the task, or the task is over); look the task up afterwards. An expiry notice carries the expired task's id, its address and its attempt count, not its data: read the task back with `recall`. To wait for work instead of polling, use `wait`.

### The tests

```sh
export RAVENTREE_TEST_DB="host=127.0.0.1 port=5432 user=postgres password=..."   # a superuser; no dbname (each test makes its own database)
cargo test --workspace                                       # unit tests, the operations, the promises, the service
target/debug/raventree-soak run --pg "$RAVENTREE_TEST_DB" \
  --pg-kill "scripts/pg-local.sh kill9 /tmp/rv-pg" --pg-start "scripts/pg-local.sh start /tmp/rv-pg 5432"
target/debug/raventree-soak mutants --pg "$RAVENTREE_TEST_DB" ...   # each broken store must fail the test
```

The schema changes only by numbered steps (`crates/store/src/steps/`); an installed step is never edited. To bring an older database up to date, call `raventree_store::upgrade`, or run each missing step file with `psql -1 -v ON_ERROR_STOP=1 -f`; a step can be run twice, and steps 2 to 7 each have an undo beside them (`0002-undo.sql` to `0007-undo.sql`; undo in reverse order). The step in force is the highest row of `raventree.schema_step` (no such table: step 1). It speaks plain HTTP: keep it on a private network or behind a TLS proxy.

What the first test shows and what it does not: [docs/first-build.md](docs/first-build.md).

## Limits

`ci/limits.env` caps clean build time, the size of `target/` and the number of dependencies; `ci/limits.sh` measures them and CI fails if they are exceeded. Raising a limit is a change that needs a reason in its commit message.

## License

Either of [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your choice.
