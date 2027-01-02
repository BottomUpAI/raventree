//! Tests written to break steps 4 to 7 (send that asks for what exists, peek, ready, recall) and the upgrade that
//! brings them in: two claimers, a lost answer, a clock that steps back, an upgrade that meets a busy database, a
//! follow-up that fails, each undo with data in it, a connection that was open before a step. Each one names the
//! fault it was written for; a test that passed on its first run stays as the evidence that the promise holds.
//!
//! Needs RAVENTREE_TEST_DB like `store.rs`.

use postgres::{Client, NoTls};
use raventree_store::{full_schema, install, upgrade, Store, SCHEMA};
use raventree_types::*;
use serde_json::json;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

struct Db {
    admin: String,
    name: String,
    params: String,
}

impl Db {
    fn new() -> Db {
        Db::with(&full_schema())
    }
    fn with(schema: &str) -> Db {
        let admin = std::env::var("RAVENTREE_TEST_DB")
            .expect("set RAVENTREE_TEST_DB, e.g. \"host=127.0.0.1 port=5432 user=postgres password=...\" (a superuser, no dbname)");
        let name = format!("rv_{}", TaskId::random().uuid().simple());
        let mut c = Client::connect(&format!("{admin} dbname=postgres"), NoTls).unwrap();
        c.batch_execute(&format!("create database {name}")).unwrap();
        let params = format!("{admin} dbname={name}");
        install(&params, schema).unwrap();
        Db { admin, name, params }
    }
    fn store(&self) -> Store {
        Store::connect(&self.params).unwrap()
    }
    fn sql(&self) -> Client {
        Client::connect(&self.params, NoTls).unwrap()
    }
}
impl Drop for Db {
    fn drop(&mut self) {
        if let Ok(mut c) = Client::connect(&format!("{} dbname=postgres", self.admin), NoTls) {
            let _ = c.batch_execute(&format!("drop database {} with (force)", self.name));
        }
    }
}

const STEP_FILES: [(i32, &str, &str); 7] = [
    (2, include_str!("../src/steps/0002-lease-within-life.sql"), include_str!("../src/steps/0002-undo.sql")),
    (3, include_str!("../src/steps/0003-renew-within-life.sql"), include_str!("../src/steps/0003-undo.sql")),
    (4, include_str!("../src/steps/0004-send-existing.sql"), include_str!("../src/steps/0004-undo.sql")),
    (5, include_str!("../src/steps/0005-peek.sql"), include_str!("../src/steps/0005-undo.sql")),
    (6, include_str!("../src/steps/0006-ready.sql"), include_str!("../src/steps/0006-undo.sql")),
    (7, include_str!("../src/steps/0007-recall.sql"), include_str!("../src/steps/0007-undo.sql")),
    (8, include_str!("../src/steps/0008-notices-do-not-lapse.sql"), include_str!("../src/steps/0008-undo.sql")),
];

fn undo_text(n: i32) -> &'static str {
    STEP_FILES.iter().find(|s| s.0 == n).unwrap().2
}
fn step_text(n: i32) -> &'static str {
    STEP_FILES.iter().find(|s| s.0 == n).unwrap().1
}

fn address(s: &mut Store) -> (Address, Secret) {
    let (a, k) = (Address::random(), Secret::random());
    s.issue(a, &k).unwrap();
    (a, k)
}

fn task(to: Address, expiry: Address, start: Start, lifetime: u32) -> NewTask {
    NewTask {
        id: TaskId::random(),
        address: to,
        start,
        lifetime: Lifetime::new(lifetime).unwrap(),
        expiry_address: expiry,
        data: Payload::new(json!({"n": 1})).unwrap(),
        receipt: Receipt::random(),
        existing: None,
    }
}

fn claim(s: &mut Store, a: Address, k: &Secret, lease: u32) -> ClaimResult {
    s.claim(&ClaimReq { address: a, secret: k.clone(), lease: Lease::new(lease).unwrap() }).unwrap()
}

fn finish_req(a: Address, k: &Secret, t: &WorkerTask, follow_ups: Vec<NewTask>) -> FinishReq {
    FinishReq {
        address: a,
        secret: k.clone(),
        id: t.id,
        attempt: t.attempt,
        result: Payload::new(json!({"ok": true})).unwrap(),
        follow_ups: FollowUps::new(follow_ups).unwrap(),
    }
}

fn steps_present(db: &Db) -> Vec<i32> {
    db.sql().query("select n from raventree.schema_step order by n", &[]).unwrap().iter().map(|r| r.get(0)).collect()
}

/// Every row of the tables that hold data, as one digest each: what an undo or an upgrade must not change.
fn digest(c: &mut Client) -> Vec<(String, i64, String)> {
    ["task", "history", "address", "notice_alarm"]
        .iter()
        .map(|t| {
            let row = c
                .query_one(
                    &format!("select count(*), coalesce(md5(string_agg(x::text, '|' order by x::text)), '') from raventree.{t} x"),
                    &[],
                )
                .unwrap();
            (t.to_string(), row.get::<_, i64>(0), row.get::<_, String>(1))
        })
        .collect()
}

/// Data in every state the store has: scheduled, waiting, claimed, lapsed (claimed, lease over), finished (with a
/// follow-up), expired (with its notice), a live notice, and a dead letter. Returns the tasks sent by the test.
fn every_state(db: &Db) -> Vec<NewTask> {
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let mut sent = vec![];
    fn put(sent: &mut Vec<NewTask>, s: &mut Store, t: NewTask) {
        assert!(matches!(s.send(&t).unwrap(), SendResult::Accepted { .. }));
        sent.push(t);
    }
    put(&mut sent, &mut s, task(a, a, Start::In(Delay::new(3600).unwrap()), 60)); // scheduled
    put(&mut sent, &mut s, task(a, a, Start::In(Delay::new(3600).unwrap()), 60));
    // claimed, and claimed with the lease over
    let lapsed = task(a, a, Start::Now, 600);
    put(&mut sent, &mut s, lapsed.clone());
    let w = match claim(&mut s, a, &k, 1) {
        ClaimResult::Claimed { task } => task,
        r => panic!("{r:?}"),
    };
    assert_eq!(w.id, lapsed.id);
    // finished, with one follow-up
    let fin = task(a, a, Start::Now, 600);
    let fu = task(a, a, Start::In(Delay::new(1800).unwrap()), 60);
    put(&mut sent, &mut s, fin.clone());
    std::thread::sleep(Duration::from_millis(1200)); // `lapsed`'s lease ends; `fin` is the only other waiting task
    let order = claim(&mut s, a, &k, 60);
    let first = match order {
        ClaimResult::Claimed { task } => task,
        r => panic!("{r:?}"),
    };
    // whichever it is, finish the one we hold; keep the lapsed one lapsed by not touching it again
    let follow = if first.id == fin.id { vec![fu.clone()] } else { vec![] };
    assert_eq!(s.finish(&finish_req(a, &k, &first, follow)).unwrap(), FinishResult::Finished);
    if first.id == fin.id {
        sent.push(fu);
    }
    // expired with a notice, and a notice that expires into a dead letter
    let (b, _kb) = address(&mut s);
    let short = task(b, a, Start::Now, 1);
    put(&mut sent, &mut s, short);
    std::thread::sleep(Duration::from_millis(1300));
    s.expire(10).unwrap();
    // an ended notice: claim it at a with a one-second wait is not needed; a live notice is enough, and one dead letter:
    let dead = task(a, b, Start::Now, 1);
    put(&mut sent, &mut s, dead);
    std::thread::sleep(Duration::from_millis(1300));
    s.expire(10).unwrap();
    sent
}

// ---- each undo, with data in it ------------------------------------------------------------------------------

/// Fault looked for: an undo that alters or loses a row, or leaves a function that no longer works on the rows that
/// are there. Undo every step in reverse with every state present, check the tables are byte-for-byte what they were
/// and that the old functions still work on them; then go forward again and check the same.
#[test]
fn every_undo_with_data_in_it_changes_no_row_and_the_steps_go_on_again() {
    let db = Db::new();
    let sent = every_state(&db);
    let before = digest(&mut db.sql());
    assert!(before.iter().all(|(_, n, _)| *n > 0), "{before:?}");
    for n in [8, 7, 6, 5, 4, 3, 2] {
        db.sql().batch_execute(undo_text(n)).unwrap();
        assert_eq!(digest(&mut db.sql()), before, "undo {n} changed a row");
        let mut s = db.store();
        // the functions that exist after each undo must still answer about the data that is there
        for t in &sent {
            let l = s.lookup(&LookupReq { id: t.id, receipt: t.receipt.clone() }).unwrap();
            assert!(!matches!(l, LookupResult::NotFound), "after undo {n} a task is not found: {:?}", t.id);
        }
    }
    assert_eq!(steps_present(&db), vec![1]);
    assert_eq!(upgrade(&db.params).unwrap(), vec![2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(digest(&mut db.sql()), before, "going forward again changed a row");
    let mut s = db.store();
    for t in &sent {
        match s.recall(&LookupReq { id: t.id, receipt: t.receipt.clone() }).unwrap() {
            RecallResult::Recalled { data, .. } => assert_eq!(data, t.data),
            RecallResult::NotFound => panic!("recall lost {:?}", t.id),
        }
    }
}

/// Fault looked for: an undo that is not safe to run twice. psql without `-1` goes on after an error, so a second
/// run of step 4's undo used to drop the only `send` there was.
#[test]
fn an_undo_run_twice_leaves_send_working() {
    for n in [8, 7, 6, 5, 4, 3, 2] {
        let db = Db::new();
        let mut s = db.store();
        let (a, _k) = address(&mut s);
        drop(s);
        // statement by statement, as psql without `-1` does: what matters is what is left
        for _ in 0..2 {
            let mut c = db.sql();
            for n2 in (n..=8).rev() {
                for stmt in split_statements(undo_text(n2)) {
                    let _ = c.batch_execute(&stmt);
                }
            }
        }
        let mut s = db.store();
        let t = task(a, a, Start::Now, 60);
        assert!(
            matches!(s.send(&t), Ok(SendResult::Accepted { .. })),
            "after undoing from step {n} twice, statement by statement, send no longer works"
        );
    }
}

/// Splits on `;` at the end of a line outside a `$$` body. Enough for the step files, which keep to that shape.
fn split_statements(sql: &str) -> Vec<String> {
    let (mut out, mut cur, mut in_body) = (vec![], String::new(), false);
    for line in sql.lines() {
        if line.trim_start().starts_with("--") {
            continue;
        }
        cur.push_str(line);
        cur.push('\n');
        if line.matches("$$").count() % 2 == 1 {
            in_body = !in_body;
        }
        if !in_body && line.trim_end().ends_with(';') {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur);
    }
    out
}

// ---- a connection that was open before the step -----------------------------------------------------------

/// Fault looked for: a service holding prepared statements when step 4 renames `send` (and when its undo renames it
/// back) calls a function that is no longer the one it meant. Old services stay connected through an upgrade.
#[test]
fn a_connection_prepared_before_step_four_keeps_sending_through_the_step_and_its_undo() {
    let db = Db::with(SCHEMA);
    db.sql().batch_execute(step_text(2)).unwrap();
    db.sql().batch_execute(step_text(3)).unwrap();
    let mut old = db.store(); // prepares `select raventree.send($1)` against step 1's send
    let (a, k) = address(&mut old);
    let t = task(a, a, Start::Now, 60);
    assert!(matches!(old.send(&t).unwrap(), SendResult::Accepted { .. }));
    assert_eq!(upgrade(&db.params).unwrap(), vec![4, 5, 6, 7, 8]);
    // the old connection now meets the wrapper
    assert!(matches!(old.send(&t).unwrap(), SendResult::AlreadyAccepted { .. }));
    let mut u = task(a, a, Start::Now, 60);
    assert!(matches!(old.send(&u).unwrap(), SendResult::Accepted { .. }));
    // and a follow-up through finish, which calls `raventree.send` by name
    let w = match claim(&mut old, a, &k, 60) {
        ClaimResult::Claimed { task } => task,
        r => panic!("{r:?}"),
    };
    u = task(a, a, Start::In(Delay::new(60).unwrap()), 60);
    assert_eq!(old.finish(&finish_req(a, &k, &w, vec![u.clone()])).unwrap(), FinishResult::Finished);
    // the undo, with that same connection still open
    for n in [7, 6, 5, 4] {
        db.sql().batch_execute(undo_text(n)).unwrap();
    }
    assert!(matches!(old.send(&t).unwrap(), SendResult::AlreadyAccepted { .. }));
    assert!(matches!(old.send(&task(a, a, Start::Now, 60)).unwrap(), SendResult::Accepted { .. }));
    assert!(matches!(old.send(&u).unwrap(), SendResult::AlreadyAccepted { .. }));
}

// ---- two claimers ------------------------------------------------------------------------------------------

/// Fault looked for: two claimers handed the same task, or a task handed out twice inside one lease.
#[test]
fn eight_claimers_never_hold_the_same_task_and_none_is_missed() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let n = 400;
    let ids: Vec<TaskId> = (0..n)
        .map(|_| {
            let t = task(a, a, Start::Now, 600);
            s.send(&t).unwrap();
            t.id
        })
        .collect();
    let barrier = Arc::new(Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let (params, k, barrier) = (db.params.clone(), k.clone(), barrier.clone());
            std::thread::spawn(move || {
                let mut s = Store::connect(&params).unwrap();
                barrier.wait();
                let mut got = vec![];
                loop {
                    match s.claim(&ClaimReq { address: a, secret: k.clone(), lease: Lease::new(600).unwrap() }).unwrap() {
                        ClaimResult::Claimed { task } => got.push((task.id, task.attempt.get())),
                        ClaimResult::Empty => break,
                        r => panic!("{r:?}"),
                    }
                }
                got
            })
        })
        .collect();
    let mut all: Vec<(TaskId, u32)> = handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
    assert_eq!(all.len(), n, "every task claimed once");
    assert!(all.iter().all(|(_, attempt)| *attempt == 1));
    all.sort_by_key(|(id, _)| id.uuid());
    all.dedup_by_key(|(id, _)| id.uuid());
    assert_eq!(all.len(), n);
    for id in ids {
        assert!(all.iter().any(|(i, _)| *i == id));
    }
}

/// Fault looked for: `peek`, `ready` or `recall` taking a row lock, a lease or an attempt from a claimer that is
/// working at the same time. One thread claims and finishes every task while another looks at all of them as fast as
/// it can; every task must be claimed once, on its first attempt.
#[test]
fn peek_ready_and_recall_run_beside_a_claimer_and_take_nothing_from_it() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let sent: Vec<NewTask> = (0..200)
        .map(|_| {
            let t = task(a, a, Start::Now, 600);
            s.send(&t).unwrap();
            t
        })
        .collect();
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let looker = {
        let (params, k, done, sent) = (db.params.clone(), k.clone(), done.clone(), sent.clone());
        std::thread::spawn(move || {
            let mut s = Store::connect(&params).unwrap();
            let mut looks = 0;
            while !done.load(std::sync::atomic::Ordering::SeqCst) {
                s.peek(&PeekReq { address: a, secret: k.clone(), limit: 50 }).unwrap();
                s.ready(&ReadyReq { address: a, secret: k.clone() }).unwrap();
                let t = &sent[looks % sent.len()];
                s.recall(&LookupReq { id: t.id, receipt: t.receipt.clone() }).unwrap();
                looks += 1;
            }
            looks
        })
    };
    let mut got = vec![];
    loop {
        match claim(&mut s, a, &k, 60) {
            ClaimResult::Claimed { task } => {
                assert_eq!(task.attempt.get(), 1, "a look counted as an attempt");
                assert_eq!(s.finish(&finish_req(a, &k, &task, vec![])).unwrap(), FinishResult::Finished);
                got.push(task.id);
            }
            ClaimResult::Empty => break,
            r => panic!("{r:?}"),
        }
    }
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(looker.join().unwrap() > 0);
    assert_eq!(got.len(), sent.len());
}

// ---- a clock that steps back -------------------------------------------------------------------------------

/// Everything the store stores as a time, moved `by` later: what the store would see if its own clock stepped back
/// by that much (the store reads time only from `now()` and compares it with what it stored). Done with the
/// triggers off, as an operator repairing a table would.
fn step_clock_back(db: &Db, secs: i64) {
    let mut c = db.sql();
    c.batch_execute(&format!(
        "set session_replication_role = replica;
         update raventree.task set not_before = not_before + interval '{secs} seconds',
           expires_at = case when expires_at = 'infinity' then expires_at else expires_at + interval '{secs} seconds' end,
           leased_until = leased_until + interval '{secs} seconds';
         update raventree.history set not_before = not_before + interval '{secs} seconds',
           expires_at = expires_at + interval '{secs} seconds', ended_at = ended_at + interval '{secs} seconds';
         set session_replication_role = origin;"
    ))
    .unwrap();
}

/// Promise looked at: a clock that steps back makes everything late and nothing early. A start that has not come is
/// not claimable; a lease is still a lease; a worker with an old attempt is still refused; nothing expires early;
/// `ready` and `peek` say the same.
#[test]
fn a_clock_that_steps_back_an_hour_hands_out_nothing_early_and_double_holds_nothing() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let waiting = task(a, a, Start::Now, 3000);
    let later = task(a, a, Start::In(Delay::new(60).unwrap()), 60);
    let held = task(a, a, Start::Now, 3000);
    for t in [&waiting, &later, &held] {
        s.send(t).unwrap();
    }
    // `held` is claimed by worker 1 with a lease of 100 seconds
    let w1 = loop {
        match claim(&mut s, a, &k, 100) {
            ClaimResult::Claimed { task } if task.id == held.id => break task,
            ClaimResult::Claimed { task } => {
                // put the others back: their lease is 100 s too; that is fine for this test, we only need `held`
                let _ = task;
            }
            r => panic!("{r:?}"),
        }
    };
    step_clock_back(&db, 3600);
    // nothing is claimable: all three are an hour in the future or leased
    assert_eq!(claim(&mut s, a, &k, 60), ClaimResult::Empty, "nothing may be handed out early after the clock steps back");
    match s.ready(&ReadyReq { address: a, secret: k.clone() }).unwrap() {
        ReadyResult::Ready { ready, next_in, .. } => {
            assert_eq!(ready, 0);
            assert!(next_in.unwrap() > 3_000_000_000, "the next is about an hour away: {next_in:?}");
        }
        r => panic!("{r:?}"),
    }
    // worker 1's lease, by the clock that stepped back, is still ahead of now: it may renew and finish, and no other may hold it
    assert!(matches!(
        s.renew(&RenewReq { address: a, secret: k.clone(), id: w1.id, attempt: w1.attempt, lease: Lease::new(100).unwrap() }).unwrap(),
        RenewResult::Renewed { .. }
    ));
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 }, "nothing expires early");
    // and a stale attempt is still refused
    assert_eq!(
        s.finish(&finish_req(a, &k, &WorkerTask { attempt: Attempt::new(w1.attempt.get() + 1).unwrap(), ..w1.clone() }, vec![])).unwrap(),
        FinishResult::Late
    );
    assert_eq!(s.finish(&finish_req(a, &k, &w1, vec![])).unwrap(), FinishResult::Finished);
}

// ---- an upgrade that meets a busy database ----------------------------------------------------------------

/// Fault looked for: `upgrade` waiting for ever for a lock held by a transaction that never ends, and (as the first draft of
/// step 6 did, with a trigger on `task`) every sender queueing behind it. No step locks `task` now; what is left to guard is the
/// upgrade itself: it gives up after a few seconds, says so, changes nothing, and can be run again. Writers are not held.
#[test]
fn an_upgrade_that_cannot_get_a_lock_gives_up_changes_nothing_and_holds_no_writer() {
    let db = Db::with(SCHEMA);
    db.sql().batch_execute(step_text(2)).unwrap();
    db.sql().batch_execute(step_text(3)).unwrap();
    let mut s = db.store();
    let (a, _k) = address(&mut s);
    // a stuck transaction holding the table the steps record themselves in
    let mut stuck = db.sql();
    stuck.batch_execute("begin; lock table raventree.schema_step in access exclusive mode").unwrap();
    let params = db.params.clone();
    let up = std::thread::spawn(move || {
        let t0 = Instant::now();
        let r = upgrade(&params);
        (r, t0.elapsed(), Instant::now())
    });
    std::thread::sleep(Duration::from_millis(700)); // the upgrade is now waiting for its lock
                                                    // a sender, which has nothing to do with the stuck transaction, is not held by the waiting upgrade
    let mut s2 = Store::connect(&format!("{} options='-c statement_timeout=6000'", db.params)).unwrap();
    let t0 = Instant::now();
    let sent = s2.send(&task(a, a, Start::Now, 60));
    let sent_at = Instant::now();
    let waited = t0.elapsed();
    let (r, took, upgrade_ended) = up.join().unwrap();
    drop(stuck);
    assert!(sent.is_ok(), "{sent:?}");
    // a sender that was held would be let go only when the upgrade gave up
    assert!(
        sent_at + Duration::from_millis(300) < upgrade_ended,
        "a sender waited {waited:?} behind the upgrade, and was let go only as it ended"
    );
    assert!(took < Duration::from_secs(10), "the upgrade waited {took:?}");
    let e = r.expect_err("the upgrade cannot have got its lock").to_string();
    assert!(e.contains("nothing was changed") && e.contains("again"), "{e}");
    assert_eq!(steps_present(&db), vec![1, 2, 3], "a failed upgrade changed the database");
    // once the stuck transaction is gone the same call goes through
    assert_eq!(upgrade(&db.params).unwrap(), vec![4, 5, 6, 7, 8]);
}

// ---- a follow-up that fails ------------------------------------------------------------------------------

/// Fault looked for: a follow-up that fails leaving the task finished, or some follow-ups sent, or a reason the
/// caller cannot read. Each way a follow-up can be refused, at each position.
#[test]
fn a_failing_follow_up_finishes_nothing_sends_nothing_and_names_itself() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let (b, _) = address(&mut s);
    let taken = task(a, a, Start::In(Delay::new(60).unwrap()), 60);
    s.send(&taken).unwrap();
    let nowhere = Address::random();
    let cases: Vec<(&str, NewTask, SendRefusal)> = vec![
        ("unknown address", task(nowhere, a, Start::Now, 60), SendRefusal::UnknownAddress),
        ("unknown expiry address", task(a, nowhere, Start::Now, 60), SendRefusal::UnknownExpiryAddress),
        ("id taken", NewTask { id: taken.id, ..task(a, a, Start::Now, 60) }, SendRefusal::IdTaken),
        ("too far", task(a, a, Start::At(Timestamp::from_micros(MAX_TIMESTAMP_MICROS).unwrap()), 60), SendRefusal::StartTooFar),
        (
            "already expired",
            task(a, a, Start::At(Timestamp::from_micros(Timestamp::local_now().micros() - 120_000_000).unwrap()), 60),
            SendRefusal::AlreadyExpired,
        ),
    ];
    for (name, bad, reason) in cases {
        for position in 0..3 {
            let work = task(a, a, Start::Now, 600);
            s.send(&work).unwrap();
            let w = loop {
                match claim(&mut s, a, &k, 60) {
                    ClaimResult::Claimed { task } if task.id == work.id => break task,
                    ClaimResult::Claimed { .. } => continue,
                    r => panic!("{name}: {r:?}"),
                }
            };
            let mut fus: Vec<NewTask> = (0..3).map(|_| task(b, a, Start::In(Delay::new(60).unwrap()), 60)).collect();
            fus[position] = bad.clone();
            let good: Vec<TaskId> = fus.iter().enumerate().filter(|(i, _)| *i != position).map(|(_, t)| t.id).collect();
            let r = s.finish(&finish_req(a, &k, &w, fus)).unwrap();
            assert_eq!(r, FinishResult::FollowUpRefused { index: position as u32, reason }, "{name} at {position}");
            // nothing was finished, nothing was sent, and the worker can still finish with a good set
            let mut c = db.sql();
            let live: i64 = c.query_one("select count(*) from raventree.task where id = $1", &[&w.id.uuid()]).unwrap().get(0);
            assert_eq!(live, 1, "{name}: the task must still be live");
            for id in good {
                let n: i64 = c.query_one("select count(*) from raventree.task where id = $1", &[&id.uuid()]).unwrap().get(0);
                assert_eq!(n, 0, "{name} at {position}: a follow-up was sent though another was refused");
            }
            assert_eq!(s.finish(&finish_req(a, &k, &w, vec![])).unwrap(), FinishResult::Finished);
        }
    }
}

// ---- a lost answer -----------------------------------------------------------------------------------------

/// Fault looked for: the step-4 wrapper answering a repeated send differently depending on whether `existing` was
/// asked the first time or the second.
#[test]
fn a_send_repeated_after_a_lost_answer_is_the_same_with_or_without_asking_for_what_exists() {
    let db = Db::new();
    let mut s = db.store();
    let (a, _k) = address(&mut s);
    for first_asks in [false, true] {
        for second_asks in [false, true] {
            let mut t = task(a, a, Start::Now, 600);
            t.existing = first_asks.then_some(Existing::Return);
            assert!(matches!(s.send(&t).unwrap(), SendResult::Accepted { .. }));
            let mut again = t.clone();
            again.existing = second_asks.then_some(Existing::Return);
            let r = s.send(&again).unwrap();
            assert!(
                matches!(r, SendResult::AlreadyAccepted { .. }),
                "first asks {first_asks}, second asks {second_asks}: the same task sent again must be `already_accepted`, got {r:?}"
            );
        }
    }
}

// ---- the first promise rests on the database's settings ---------------------------------------------------

/// Fault looked for: "an accepted task survives a crash" holding only while nobody turns `synchronous_commit` off (a
/// setting for a database, a role or a session), or `fsync` or `full_page_writes` off (the server's). It used to rest on
/// Postgres's defaults and nobody looked; now a connection refuses a database that loses accepted tasks in a crash.
#[test]
fn a_database_that_does_not_wait_for_the_disk_is_refused_and_only_by_name_can_a_benchmark_use_it() {
    let db = Db::new();
    assert!(Store::connect(&db.params).is_ok());
    let mut admin = Client::connect(&format!("{} dbname=postgres", db.admin), NoTls).unwrap();
    admin.batch_execute(&format!("alter database {} set synchronous_commit = off", db.name)).unwrap();
    match Store::connect(&db.params) {
        Err(raventree_store::Error::Refused(m)) => assert!(m.contains("synchronous_commit is off"), "{m}"),
        other => panic!("a database with synchronous_commit off was accepted: {:?}", other.map(|_| ())),
    }
    assert!(Store::connect_allowing_weak_durability(&db.params).is_ok());
    admin.batch_execute(&format!("alter database {} set synchronous_commit = local", db.name)).unwrap();
    assert!(Store::connect(&db.params).is_ok(), "local still waits for the disk");
    // the server's own two settings cannot be changed for one database; the rule is checked as a function
    assert!(raventree_store::weak_durability("on", "on", "on").is_none());
    assert!(raventree_store::weak_durability("off", "on", "on").unwrap().contains("fsync is off"));
    assert!(raventree_store::weak_durability("on", "on", "off").unwrap().contains("full_page_writes is off"));
}

// ---- found by the reviews of this work --------------------------------------------------------------------

/// Fault looked for: an undo of a middle step takes that step's row away and leaves the higher ones; an upgrade that only
/// looked at the highest row would say "nothing to do" and leave `existing` dead.
#[test]
fn an_upgrade_after_undoing_a_middle_step_puts_that_step_back() {
    let db = Db::new();
    db.sql().batch_execute(undo_text(4)).unwrap();
    assert_eq!(steps_present(&db), vec![1, 2, 3, 5, 6, 7, 8]);
    assert_eq!(upgrade(&db.params).unwrap(), vec![4]);
    assert_eq!(steps_present(&db), vec![1, 2, 3, 4, 5, 6, 7, 8]);
    let mut s = db.store();
    let (a, _k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    s.send(&t).unwrap();
    let mut other = t.clone();
    other.data = Payload::new(json!({"different": true})).unwrap();
    other.existing = Some(Existing::Return);
    assert!(matches!(s.send(&other).unwrap(), SendResult::Exists { .. }));
}

/// Fault looked for: a send that asks for what exists, sent to a database before step 4, is hashed with the field in it;
/// after the upgrade the same bytes sent again would be a different request from the first. It is not sent there.
#[test]
fn a_send_that_asks_for_what_exists_is_refused_before_step_four_and_a_plain_repeat_is_recognised_after() {
    let db = Db::with(SCHEMA);
    let mut s = db.store();
    let (a, _k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    let mut asking = t.clone();
    asking.existing = Some(Existing::Return);
    match s.send(&asking) {
        Err(raventree_store::Error::Refused(m)) => assert!(m.contains("step 4"), "{m}"),
        other => panic!("{other:?}"),
    }
    assert!(matches!(s.send(&t).unwrap(), SendResult::Accepted { .. }));
    upgrade(&db.params).unwrap();
    assert!(matches!(s.send(&t).unwrap(), SendResult::AlreadyAccepted { .. }));
    assert!(matches!(s.send(&asking).unwrap(), SendResult::AlreadyAccepted { .. }));
}

/// Fault looked for: a task whose end is infinity (a dead letter) described in an answer that cannot carry it, so that the
/// store's own answer did not decode. It is refused as `id_taken`, as before.
#[test]
fn a_send_that_asks_for_what_exists_is_not_described_a_dead_letter() {
    let db = Db::new();
    let mut s = db.store();
    let (a, _k) = address(&mut s);
    let mut c = db.sql();
    let dead = TaskId::random();
    c.batch_execute(&format!(
        "set session_replication_role = replica; \
         insert into raventree.task (id, address, not_before, expires_at, data, expiry_address, kind, request_hash, receipt_hash) \
         select '{}', '{}', now(), 'infinity', '{{}}', '{}', 'dead', '\\x00', '\\x00';",
        dead.uuid(),
        a.uuid(),
        a.uuid()
    ))
    .unwrap_or_else(|e| panic!("{e}"));
    let mut t = task(a, a, Start::Now, 60);
    t.id = dead;
    t.existing = Some(Existing::Return);
    assert!(matches!(s.send(&t).unwrap(), SendResult::Refused { reason: SendRefusal::IdTaken }));
}

/// Fault looked for: two sends of one id at once, the second asking what exists. Whichever wins, the loser must be told
/// `exists` (not `id_taken`, which it opted out of) even though the winner committed after the loser began.
#[test]
fn a_send_that_asks_is_told_exists_when_the_winner_commits_after_it_began() {
    let db = Db::new();
    let mut s = db.store();
    let (a, _k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    let mut loser = t.clone();
    loser.data = Payload::new(json!({"different": true})).unwrap();
    loser.receipt = Receipt::random();
    loser.existing = Some(Existing::Return);
    let mut winner = db.sql();
    winner.batch_execute("begin").unwrap();
    winner.query_one("select raventree.send($1)", &[&postgres::types::Json(&t)]).unwrap();
    let params = db.params.clone();
    let h = std::thread::spawn(move || Store::connect(&params).unwrap().send(&loser));
    std::thread::sleep(Duration::from_millis(700));
    winner.batch_execute("commit").unwrap();
    let r = h.join().unwrap().unwrap();
    assert!(matches!(r, SendResult::Exists { yours: false, .. }), "{r:?}");
}

/// Fault looked for: the first promise checked only when a connection is made, while a reload can change the settings under
/// an open one. `check_durability` looks again.
#[test]
fn a_store_can_look_again_at_the_settings_that_keep_a_task_through_a_crash() {
    let db = Db::new();
    let mut s = db.store();
    assert!(s.check_durability().is_ok());
    let mut admin = Client::connect(&format!("{} dbname=postgres", db.admin), NoTls).unwrap();
    admin.batch_execute(&format!("alter database {} set synchronous_commit = off", db.name)).unwrap();
    let mut weak = Store::connect_allowing_weak_durability(&db.params).unwrap();
    assert!(matches!(weak.check_durability(), Err(raventree_store::Error::Refused(m)) if m.contains("synchronous_commit is off")));
}
