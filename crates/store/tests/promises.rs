//! Every promise PROTOCOL.md makes, the check that shows it, and the breakages that check must catch.
//!
//! A test that has never been seen failing shows nothing. So for each promise there is (1) a `check` that returns
//! `Err(why)` when the promise does not hold, run against the real schema, where it must pass; and (2) a list of
//! `breaks`: the schema with one line changed so that the promise is false, run against the same check, where it
//! must fail. A promise whose check passes on a broken store is not shown by that check.
//!
//! `every_promise_in_the_protocol_has_a_check` reads the numbered list under "What the store promises" in PROTOCOL.md:
//! a promise added there without an entry here fails that test, so a claim cannot be made without something that
//! makes it true and something that shows it failing.
//!
//! Needs RAVENTREE_TEST_DB like `store.rs`.

use postgres::{Client, NoTls};
use raventree_store::{full_schema, install, Store};
use raventree_types::*;
use serde_json::json;
use std::time::Duration;

struct Db {
    admin: String,
    name: String,
    params: String,
}
impl Db {
    fn with(schema: &str) -> Db {
        let admin = std::env::var("RAVENTREE_TEST_DB").expect("set RAVENTREE_TEST_DB (see store.rs)");
        let name = format!("rv_{}", TaskId::random().uuid().simple());
        Client::connect(&format!("{admin} dbname=postgres"), NoTls).unwrap().batch_execute(&format!("create database {name}")).unwrap();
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

type Check = fn(&Db) -> Result<(), String>;

/// One line of the schema changed so that a promise is false: `from` is replaced by `to` in the named function (or, with
/// an empty `function`, anywhere), at its last definition (a later step redefines a function: the last one is in force).
struct Break {
    name: &'static str,
    function: &'static str,
    from: &'static str,
    to: &'static str,
    /// A second edit in the same function, for a breakage that needs two (a function made volatile, and then made to write).
    also: Option<(&'static str, &'static str)>,
}

struct Promise {
    /// Where it is made: `protocol:N` is the Nth of "What the store promises"; others are named where they are claimed.
    id: &'static str,
    says: &'static str,
    /// What makes it true: a constraint, a function, a type.
    made_true_by: &'static str,
    check: Check,
    breaks: &'static [Break],
}

fn broken(schema: &str, b: &Break) -> String {
    let first = b.function.ends_with("@first");
    let fname = b.function.trim_end_matches("@first");
    let (lo, hi) = if b.function.is_empty() {
        (0, schema.len())
    } else {
        let needle = format!("function raventree.{fname}(");
        let at = if first { schema.find(&needle) } else { schema.rfind(&needle) }.unwrap_or_else(|| panic!("no function {}", b.function));
        let end = at + schema[at..].find("end $$;").or_else(|| schema[at..].find("$$;")).map(|e| e + 3).unwrap_or(schema.len() - at);
        (at, end.min(schema.len()))
    };
    let body = &schema[lo..hi];
    let i = match if first { body.find(b.from) } else { body.rfind(b.from) } {
        Some(i) => i,
        None => panic!("break {}: {:?} is not in {}", b.name, b.from, b.function),
    };
    let mut out = String::with_capacity(schema.len());
    out.push_str(&schema[..lo + i]);
    out.push_str(b.to);
    out.push_str(&schema[lo + i + b.from.len()..]);
    match b.also {
        None => out,
        Some((from, to)) => {
            // the second edit is made in the function as it now stands
            let at = out[lo..].find(from).map(|j| lo + j).unwrap_or_else(|| panic!("break {}: second edit {from:?} is not there", b.name));
            out.replace_range(at..at + from.len(), to);
            out
        }
    }
}

// ---- small helpers ------------------------------------------------------------------------------------------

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
        data: Payload::new(json!({"secret-ish": "data"})).unwrap(),
        receipt: Receipt::random(),
        existing: None,
    }
}
fn claim(s: &mut Store, a: Address, k: &Secret, lease: u32) -> ClaimResult {
    s.claim(&ClaimReq { address: a, secret: k.clone(), lease: Lease::new(lease).unwrap() })
        .map_err(|e| e.to_string())
        .unwrap_or_else(|e| panic!("{e}"))
}
fn finish_req(a: Address, k: &Secret, w: &WorkerTask) -> FinishReq {
    FinishReq { address: a, secret: k.clone(), id: w.id, attempt: w.attempt, result: Payload::empty(), follow_ups: FollowUps::default() }
}
fn ok<T, E: std::fmt::Display>(r: Result<T, E>, what: &str) -> Result<T, String> {
    r.map_err(|e| format!("{what}: {e}"))
}
fn expect(cond: bool, why: impl FnOnce() -> String) -> Result<(), String> {
    if cond {
        Ok(())
    } else {
        Err(why())
    }
}
fn nap(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

// ---- the checks ---------------------------------------------------------------------------------------------

/// protocol:1 An accepted task survives a crash: the connection refuses a database that does not wait for the disk.
fn durable(db: &Db) -> Result<(), String> {
    let mut admin = Client::connect(&format!("{} dbname=postgres", db.admin), NoTls).unwrap();
    admin.batch_execute(&format!("alter database {} set synchronous_commit = off", db.name)).unwrap();
    let r = Store::connect(&db.params);
    admin.batch_execute(&format!("alter database {} reset synchronous_commit", db.name)).unwrap();
    expect(r.is_err(), || "a database with synchronous_commit off was accepted".into())
}

/// protocol:2 A task leaves the table only in a transaction that records what became of it.
fn leaves_with_a_record(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    ok(s.send(&t), "send")?;
    let mut c = db.sql();
    let r = c.batch_execute(&format!("delete from raventree.task where id = '{}'", t.id.uuid()));
    expect(r.is_err(), || "a task was deleted with nothing in history".into())?;
    // and the history row alone, with the task still live
    let r = c.batch_execute(&format!(
        "insert into raventree.history (id, address, kind, not_before, expires_at, expiry_address, data, attempt, ended_at, outcome, result)
         select id, address, kind, not_before, expires_at, expiry_address, data, attempt, expires_at - interval '1 second', 'finished', '{{}}' from raventree.task where id = '{}'",
        t.id.uuid()
    ));
    expect(r.is_err(), || "a task was in history and still live".into())
}

/// protocol:3 Every task ends exactly once, finished or expired: not finished once it is due, not expired before.
fn ends_once(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    ok(s.send(&t), "send")?;
    let w = match claim(&mut s, a, &k, 30) {
        ClaimResult::Claimed { task } => task,
        r => return Err(format!("{r:?}")),
    };
    let req = finish_req(a, &k, &w);
    expect(ok(s.finish(&req), "finish")? == FinishResult::Finished, || "first finish".into())?;
    expect(ok(s.finish(&req), "finish again")? == FinishResult::AlreadyFinished, || "a second finish was not `already_finished`".into())?;
    expect(ok(s.expire(100), "expire")? == ExpireResult::Expired { count: 0 }, || "a finished task expired too".into())?;
    // history cannot be made to say finished after the due time, nor expired before it. The expired row comes with a notice
    // in the same transaction, so that the rule about the notice is not what refuses it.
    let mut c = db.sql();
    let r = c.batch_execute(
        "insert into raventree.history (id, address, kind, not_before, expires_at, expiry_address, data, attempt, ended_at, outcome, result)
         select gen_random_uuid(), address, kind, not_before, expires_at, expiry_address, data, 0, expires_at, 'finished', '{}' from raventree.history limit 1",
    );
    expect(r.is_err(), || "history accepted a task finished at its due time".into())?;
    let notice = TaskId::random().uuid();
    let r = c.batch_execute(&format!(
        "insert into raventree.task (id, address, kind, not_before, expires_at, expiry_address, data)
         select '{notice}', address, 'notice', now(), now() + interval '1 hour', address, '{{}}' from raventree.history limit 1;
         insert into raventree.history (id, address, kind, not_before, expires_at, expiry_address, data, attempt, ended_at, outcome, notice_id)
         select gen_random_uuid(), address, kind, not_before, expires_at, expiry_address, data, 0, expires_at - interval '5 seconds', 'expired', '{notice}' from raventree.history limit 1;"
    ));
    expect(r.is_err(), || "history accepted a task expired before it was due".into())
}

/// protocol:4 An answer from a lease that has ended, or from an old attempt, is refused.
fn stale_answers(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    ok(s.send(&t), "send")?;
    let w = match claim(&mut s, a, &k, 1) {
        ClaimResult::Claimed { task } => task,
        r => return Err(format!("{r:?}")),
    };
    nap(1300);
    let renew = RenewReq { address: a, secret: k.clone(), id: w.id, attempt: w.attempt, lease: Lease::new(30).unwrap() };
    expect(matches!(ok(s.renew(&renew), "renew")?, RenewResult::Late), || "a lease that had ended was renewed".into())?;
    expect(ok(s.finish(&finish_req(a, &k, &w)), "finish")? == FinishResult::Late, || "an answer from an ended lease was accepted".into())?;
    // a second holder; the first's answer (old attempt) must be refused while the second's lease runs
    let w2 = match claim(&mut s, a, &k, 30) {
        ClaimResult::Claimed { task } => task,
        r => return Err(format!("second claim: {r:?}")),
    };
    expect(ok(s.finish(&finish_req(a, &k, &w)), "old attempt")? == FinishResult::Late, || {
        "an answer from an old attempt was accepted".into()
    })?;
    expect(ok(s.finish(&finish_req(a, &k, &w2)), "finish")? == FinishResult::Finished, || "the current holder's answer was refused".into())
}

/// protocol:5 A lease never outlasts its task, for claim and for renew.
fn lease_within_life(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 3);
    let SendResult::Accepted { expires_at, .. } = ok(s.send(&t), "send")? else { return Err("not accepted".into()) };
    let w = match claim(&mut s, a, &k, 3600) {
        ClaimResult::Claimed { task } => task,
        r => return Err(format!("{r:?}")),
    };
    expect(w.leased_until.micros() <= expires_at.micros(), || "claim gave a lease past the task's end".into())?;
    let renew = RenewReq { address: a, secret: k.clone(), id: w.id, attempt: w.attempt, lease: Lease::new(3600).unwrap() };
    match ok(s.renew(&renew), "renew")? {
        RenewResult::Renewed { leased_until } => {
            expect(leased_until.micros() <= expires_at.micros(), || "renew gave a lease past the task's end".into())
        }
        r => Err(format!("{r:?}")),
    }
}

/// protocol:6 An expiry notice is itself a task, and it never expires: it waits at its address until someone finishes it.
fn notices_never_lapse(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let (b, kb) = address(&mut s);
    let t = task(a, b, Start::Now, 1);
    ok(s.send(&t), "send")?;
    nap(1300);
    expect(ok(s.expire(10), "expire")? == ExpireResult::Expired { count: 1 }, || "the task did not expire".into())?;
    let notice = match ok(s.lookup(&LookupReq { id: t.id, receipt: t.receipt.clone() }), "lookup")? {
        LookupResult::Expired { notice } => notice,
        r => return Err(format!("{r:?}")),
    };
    let mut c = db.sql();
    let (kind, exp): (String, String) = {
        let r = ok(
            c.query_one("select kind::text, expires_at::text from raventree.task where id = $1", &[&notice.uuid()]),
            "the notice is not a live task",
        )?;
        (r.get(0), r.get(1))
    };
    expect(kind == "notice", || format!("the notice is a {kind}"))?;
    expect(exp == "infinity", || format!("the notice ends at {exp}"))?;
    // three days in which nobody looks: the notice is still there, still claimable, and nothing has been made of it
    c.batch_execute(&format!(
        "set session_replication_role = replica; update raventree.task set not_before = not_before - interval '3 days' where id = '{}'; set session_replication_role = origin;",
        notice.uuid()
    ))
    .unwrap();
    // the notice does not end; it tells a person (one dead letter, made by the next promise's rule), and is still a live notice
    ok(s.expire(10), "expire after the days")?;
    let live: i64 =
        ok(c.query_one("select count(*) from raventree.task where kind = 'notice' and id = $1", &[&notice.uuid()]), "count")?.get(0);
    expect(live == 1, || "the notice is gone".into())?;
    let w = match claim(&mut s, b, &kb, 30) {
        ClaimResult::Claimed { task } => task,
        r => return Err(format!("the notice was not claimable by the expiry address: {r:?}")),
    };
    expect(w.id == notice, || "a different task was claimed".into())?;
    expect(w.expires_at == Expires::Never, || "the claimed notice has an end".into())
}

/// protocol:6 (the alarm) A notice nobody finished in an hour tells a person: one dead letter, once, and the notice stays.
fn unread_notice_tells_once(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let (b, kb) = address(&mut s);
    let t = task(a, b, Start::Now, 1);
    ok(s.send(&t), "send")?;
    nap(1300);
    ok(s.expire(10), "expire")?;
    let notice = match ok(s.lookup(&LookupReq { id: t.id, receipt: t.receipt.clone() }), "lookup")? {
        LookupResult::Expired { notice } => notice,
        r => return Err(format!("{r:?}")),
    };
    let mut c = db.sql();
    let mut age = |minutes: i32| {
        c.batch_execute(&format!(
            "set session_replication_role = replica; update raventree.task set not_before = not_before - interval '{minutes} minutes' where id = '{}'; set session_replication_role = origin;",
            notice.uuid()
        ))
        .unwrap()
    };
    let dead = |c: &mut Client| -> i64 { c.query_one("select count(*) from raventree.task where kind = 'dead'", &[]).unwrap().get(0) };
    age(59);
    ok(s.expire(10), "expire at 59 minutes")?;
    let mut c = db.sql();
    expect(dead(&mut c) == 0, || "a dead letter before the hour".into())?;
    c.batch_execute(&format!("set session_replication_role = replica; update raventree.task set not_before = not_before - interval '2 minutes' where id = '{}'; set session_replication_role = origin;", notice.uuid())).unwrap();
    ok(s.expire(10), "expire at 61 minutes")?;
    ok(s.expire(10), "expire again")?;
    ok(s.expire(10), "expire a third time")?;
    let n = dead(&mut c);
    expect(n == 1, || format!("{n} dead letters for one notice"))?;
    let named: i64 = ok(
        c.query_one(
            "select count(*) from raventree.task where kind = 'dead' and data ->> 'expired' = $1 and data ->> 'task' = $2",
            &[&notice.uuid().to_string(), &t.id.uuid().to_string()],
        ),
        "count",
    )?
    .get(0);
    expect(named == 1, || "the dead letter does not name the notice and the task".into())?;
    let w = match claim(&mut s, b, &kb, 30) {
        ClaimResult::Claimed { task } => task,
        r => return Err(format!("the notice is not there for its reader after the alarm: {r:?}")),
    };
    expect(w.id == notice, || "a different task was claimed".into())
}

/// A secret is needed to claim, renew, finish, peek and ready: knowing an address lets you send to it, not read from it.
fn an_address_is_not_readable_without_its_secret(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    ok(s.send(&t), "send")?;
    let bad = Secret::random();
    expect(matches!(claim(&mut s, a, &bad, 30), ClaimResult::BadSecret), || "claim with a wrong secret".into())?;
    expect(matches!(ok(s.peek(&PeekReq { address: a, secret: bad.clone(), limit: 5 }), "peek")?, PeekResult::BadSecret), || {
        "peek with a wrong secret".into()
    })?;
    expect(matches!(ok(s.ready(&ReadyReq { address: a, secret: bad.clone() }), "ready")?, ReadyResult::BadSecret), || {
        "ready with a wrong secret".into()
    })?;
    let w = match claim(&mut s, a, &k, 30) {
        ClaimResult::Claimed { task } => task,
        r => return Err(format!("{r:?}")),
    };
    let mut f = finish_req(a, &k, &w);
    f.secret = bad.clone();
    expect(ok(s.finish(&f), "finish")? == FinishResult::BadSecret, || "finish with a wrong secret".into())?;
    let renew = RenewReq { address: a, secret: bad, id: w.id, attempt: w.attempt, lease: Lease::new(30).unwrap() };
    expect(matches!(ok(s.renew(&renew), "renew")?, RenewResult::BadSecret), || "renew with a wrong secret".into())
}

/// Look up and recall answer only the holder of the receipt.
fn only_the_receipt_holder_reads_back(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, k) = address(&mut s);
    // one that is live, one that finished, one that expired: a stranger, holding no receipt, is told nothing of any of them by lookup or recall (a send that asks for what exists is told the state and times of a task whose id it knows, never its data: see `exists_never_shows_data`)
    let t = task(a, a, Start::In(Delay::new(3600).unwrap()), 60);
    ok(s.send(&t), "send")?;
    let done = task(a, a, Start::Now, 60);
    ok(s.send(&done), "send")?;
    let w = match claim(&mut s, a, &k, 30) {
        ClaimResult::Claimed { task } => task,
        r => return Err(format!("{r:?}")),
    };
    expect(ok(s.finish(&finish_req(a, &k, &w)), "finish")? == FinishResult::Finished, || "finish".into())?;
    let gone = task(a, a, Start::Now, 1);
    ok(s.send(&gone), "send")?;
    nap(1300);
    ok(s.expire(10), "expire")?;
    for mine in [&t, &done, &gone] {
        let stranger = LookupReq { id: mine.id, receipt: Receipt::random() };
        expect(matches!(ok(s.lookup(&stranger), "lookup")?, LookupResult::NotFound), || "lookup answered a stranger".into())?;
        expect(matches!(ok(s.recall(&stranger), "recall")?, RecallResult::NotFound), || "recall gave a stranger the task".into())?;
    }
    expect(matches!(ok(s.recall(&LookupReq { id: t.id, receipt: t.receipt.clone() }), "recall")?, RecallResult::Recalled { .. }), || {
        "recall refused the holder".into()
    })
}

/// Claim never hands out a task before its start, and ready says the same as claim.
fn start_times_and_ready(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, k) = address(&mut s);
    ok(s.send(&task(a, a, Start::In(Delay::new(3600).unwrap()), 60)), "send later")?;
    expect(matches!(claim(&mut s, a, &k, 30), ClaimResult::Empty), || "a task was handed out before its start".into())?;
    // one that is overdue but not yet collected by the expirer: not claimable, and ready must not count it
    let late = task(a, a, Start::Now, 1);
    ok(s.send(&late), "send")?;
    nap(1300);
    expect(matches!(claim(&mut s, a, &k, 30), ClaimResult::Empty), || "a task past its end was handed out".into())?;
    match ok(s.ready(&ReadyReq { address: a, secret: k.clone() }), "ready")? {
        ReadyResult::Ready { ready, .. } => expect(ready == 0, || format!("ready counted {ready} where claim has nothing")),
        r => Err(format!("{r:?}")),
    }
}

/// A task lives at most an hour after its start (the database says so, not only the types).
fn one_hour(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let mut c = db.sql();
    let r = c.batch_execute(&format!(
        "insert into raventree.task (id, address, not_before, expires_at, expiry_address, data, receipt_hash, request_hash)
         values (gen_random_uuid(), '{}', now(), now() + interval '2 hours', '{}', '{{}}', sha256('a'), sha256('b'))",
        a.uuid(),
        a.uuid()
    ));
    expect(r.is_err(), || "the database accepted a task that lives two hours".into())
}

/// Sending the same task again is harmless; a different task with the same id is refused.
fn send_repeats(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    expect(matches!(ok(s.send(&t), "send")?, SendResult::Accepted { .. }), || "not accepted".into())?;
    expect(matches!(ok(s.send(&t), "repeat")?, SendResult::AlreadyAccepted { .. }), || "a repeat was not `already_accepted`".into())?;
    // the same send asking what exists is the same request: `existing` says what to do about a clash, it is not part of the task
    let mut asking = t.clone();
    asking.existing = Some(Existing::Return);
    expect(matches!(ok(s.send(&asking), "repeat, asking")?, SendResult::AlreadyAccepted { .. }), || {
        "the same send with `existing` was not `already_accepted`".into()
    })?;
    let mut other = t.clone();
    other.data = Payload::new(json!({"different": true})).unwrap();
    expect(matches!(ok(s.send(&other), "different")?, SendResult::Refused { reason: SendRefusal::IdTaken }), || {
        "a different task with the same id was not refused".into()
    })
}

/// A send that asks for what exists is told where the task is and never what it says.
fn exists_never_shows_data(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    ok(s.send(&t), "send")?;
    let mut other = t.clone();
    other.data = Payload::new(json!({"different": true})).unwrap();
    other.receipt = Receipt::random();
    other.existing = Some(Existing::Return);
    let mut c = db.sql();
    let raw: serde_json::Value = c
        .query_one("select raventree.send($1)", &[&postgres::types::Json(&other)])
        .map_err(|e| e.to_string())?
        .get::<_, postgres::types::Json<serde_json::Value>>(0)
        .0;
    let keys: Vec<&str> = raw.as_object().map(|o| o.keys().map(|k| k.as_str()).collect()).unwrap_or_default();
    let allowed = ["result", "yours", "state", "not_before", "expires_at"];
    expect(raw["result"] == "exists" && raw["state"].is_string() && raw["yours"] == false, || {
        format!("a stranger asking was not told `exists`: {raw}")
    })?;
    expect(keys.iter().all(|k| allowed.contains(k)), || format!("the answer to a stranger has {keys:?}"))
}

/// Peek, ready and recall look and change nothing: no attempt, no lease.
fn looking_changes_nothing(db: &Db) -> Result<(), String> {
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    ok(s.send(&t), "send")?;
    ok(s.peek(&PeekReq { address: a, secret: k.clone(), limit: 5 }), "peek")?;
    ok(s.ready(&ReadyReq { address: a, secret: k.clone() }), "ready")?;
    ok(s.recall(&LookupReq { id: t.id, receipt: t.receipt.clone() }), "recall")?;
    match claim(&mut s, a, &k, 30) {
        ClaimResult::Claimed { task } => expect(task.attempt.get() == 1, || format!("the first claim was attempt {}", task.attempt.get())),
        r => Err(format!("a look hid the task from the real worker: {r:?}")),
    }
}

/// A send never takes a lock that every other committing send must wait for. `NOTIFY` does: a transaction that notifies takes a
/// database-wide lock at commit and holds it until the commit is on disk, so sends run one at a time. (Measured on step 6 as first
/// written: 32 clients sending went from 385 to 26 a second.) Nothing in the schema may notify or take an advisory lock.
fn commits_do_not_queue_behind_each_other(db: &Db) -> Result<(), String> {
    let mut c = db.sql();
    let bad: Vec<String> = c
        .query(
            "select p.oid::regprocedure::text from pg_proc p
              where p.pronamespace = 'raventree'::regnamespace and (p.prosrc ilike '%pg_notify%' or p.prosrc ilike '%notify %' or p.prosrc ilike '%pg_advisory%')",
            &[],
        )
        .map_err(|e| e.to_string())?
        .iter()
        .map(|r| r.get(0))
        .collect();
    expect(bad.is_empty(), || format!("functions that notify or lock the whole database: {bad:?}"))?;
    let t: i64 = c
        .query_one(
            "select count(*) from pg_trigger where tgrelid in ('raventree.task'::regclass, 'raventree.history'::regclass) and not tgisinternal
               and tgname not in ('task_update', 'history_frozen', 'task_in', 'task_out', 'history_in')",
            &[],
        )
        .map_err(|e| e.to_string())?
        .get(0);
    expect(t == 0, || format!("{t} triggers on the task tables beyond the rules"))
}

// ---- the registry ------------------------------------------------------------------------------------------

const PROMISES: &[Promise] = &[
    Promise {
        id: "protocol:1",
        says: "An accepted task survives a crash of the store, the worker or the sender.",
        made_true_by: "Postgres's own log, with `Store::connect` refusing a database whose fsync, synchronous_commit or full_page_writes would lose it; the soak test kills Postgres with SIGKILL.",
        check: durable,
        breaks: &[],
    },
    Promise {
        id: "protocol:2",
        says: "A task leaves the table only in a transaction that records what became of it.",
        made_true_by: "Deferred constraint triggers `task_out`, `history_in`, `task_in` on every commit; the functions follow them.",
        check: leaves_with_a_record,
        breaks: &[
            Break { name: "no-task_out-trigger", function: "", from: "create constraint trigger task_out after delete on raventree.task deferrable initially deferred\n  for each row execute function raventree._check_commit();", to: "", also: None },
            Break { name: "no-history_in-trigger", function: "", from: "create constraint trigger history_in after insert on raventree.history deferrable initially deferred\n  for each row execute function raventree._check_commit();", to: "", also: None },
        ],
    },
    Promise {
        id: "protocol:3",
        says: "Every task ends exactly once: finished or expired.",
        made_true_by: "The primary key of `history`; checks `finished_in_time` and `expired_when_due`; finish answering `already_finished`; expire taking only live tasks.",
        check: ends_once,
        breaks: &[
            Break { name: "finished-after-due-allowed", function: "", from: "add constraint finished_in_time check (outcome <> 'finished' or ended_at < expires_at),", to: "add constraint finished_in_time check (true),", also: None },
            Break { name: "expired-before-due-allowed", function: "", from: "add constraint expired_when_due check (outcome <> 'expired' or ended_at >= expires_at);", to: "add constraint expired_when_due check (true);", also: None },
            Break { name: "second-finish-not-recognised", function: "finish", from: "and outcome = 'finished' and attempt = v_att) then\n      return '{\"result\":\"already_finished\"}';", to: "and outcome = 'nothing') then\n      return '{\"result\":\"already_finished\"}';", also: None },
        ],
    },
    Promise {
        id: "protocol:4",
        says: "An answer from a lease that has ended is refused.",
        made_true_by: "`finish` compares the attempt, the lease and the task's end; `renew` only renews a running lease.",
        check: stale_answers,
        breaks: &[
            Break { name: "finish-ignores-attempt", function: "finish", from: "if t.attempt <> v_att or t.leased_until <= now() or t.expires_at <= now() then", to: "if t.leased_until <= now() or t.expires_at <= now() then", also: None },
            Break { name: "finish-ignores-lease-end", function: "finish", from: "if t.attempt <> v_att or t.leased_until <= now() or t.expires_at <= now() then", to: "if t.attempt <> v_att or t.expires_at <= now() then", also: None },
            Break { name: "renew-revives-an-ended-lease", function: "renew", from: "and leased_until > now() and expires_at > now()", to: "and expires_at > now()", also: None },
        ],
    },
    Promise {
        id: "protocol:5",
        says: "A lease never outlasts its task.",
        made_true_by: "`least(..., expires_at)` in claim (step 2) and renew (step 3).",
        check: lease_within_life,
        breaks: &[
            Break { name: "claim-lease-uncut", function: "claim", from: "leased_until = least(now() + (r->>'lease')::int * interval '1 second', k.expires_at)", to: "leased_until = now() + (r->>'lease')::int * interval '1 second'", also: None },
            Break { name: "renew-lease-uncut", function: "renew", from: "least(expires_at, greatest(leased_until, now() + (r->>'lease')::int * interval '1 second'))", to: "greatest(leased_until, now() + (r->>'lease')::int * interval '1 second')", also: None },
        ],
    },
    Promise {
        id: "protocol:6a",
        says: "An expiry notice is itself a task, and it never expires: it waits at its address until someone finishes it.",
        made_true_by: "`expire` (step 8) inserts the notice in the same transaction (`history_in` refuses an expiry without one) with an end of infinity, which the `lifetime` check allows for a notice.",
        check: notices_never_lapse,
        breaks: &[
            Break { name: "notices-have-an-end", function: "expire", from: "            case t.kind when 'task' then now() else t.not_before end, 'infinity',\n", to: "            case t.kind when 'task' then now() else t.not_before end, now() + interval '1 hour',\n", also: None },
            Break { name: "notice-goes-to-the-wrong-address", function: "expire", from: "values (v_notice, case t.kind when 'task' then t.expiry_address else t.address end, 'notice',", to: "values (v_notice, t.address, 'notice',", also: None },
        ],
    },
    Promise {
        id: "protocol:6b",
        says: "A notice that has waited an hour unfinished makes one dead letter, once, that names it and the task it was about; the notice stays.",
        made_true_by: "`expire` (step 8) looks at the live notices older than an hour; `notice_alarm` (a primary key on the notice, `pending` until told) lets a notice be made into a letter once.",
        check: unread_notice_tells_once,
        breaks: &[
            Break { name: "alarm-never", function: "expire", from: "n.not_before <= now() - interval '1 hour'", to: "false", also: None },
            Break { name: "alarm-too-early", function: "expire", from: "n.not_before <= now() - interval '1 hour'", to: "n.not_before <= now() - interval '1 minute'", also: None },
            Break { name: "alarm-twice", function: "expire", from: "where a.state = 'pending' and n.not_before <= now() - interval '1 hour'", to: "where n.not_before <= now() - interval '1 hour'", also: Some(("update raventree.notice_alarm set state = 'told', dead = v_dead, made_at = now() where notice = t.id;", "perform 1;")) },
        ],
    },
    Promise {
        id: "address",
        says: "Knowing an address lets you send to it, not read from it.",
        made_true_by: "`_auth` (a hash of the secret) at the top of claim, renew, finish, peek and ready.",
        check: an_address_is_not_readable_without_its_secret,
        breaks: &[
            Break { name: "auth-always-true", function: "_auth", from: "$$ select exists (select 1 from raventree.address where id = p_address and secret_hash = sha256(decode(p_secret, 'hex'))) $$;", to: "$$ select true $$;", also: None },
        ],
    },
    Promise {
        id: "receipt",
        says: "Only the sender, who holds the receipt, can look up or read back a task.",
        made_true_by: "`lookup` and `recall` select `receipt_hash = sha256(receipt)`.",
        check: only_the_receipt_holder_reads_back,
        breaks: &[
            Break { name: "recall-ignores-the-receipt", function: "recall", from: "from raventree.task where id = v_id and receipt_hash = v_hash;", to: "from raventree.task where id = v_id;", also: None },
            Break { name: "recall-history-ignores-the-receipt", function: "recall", from: "from raventree.history where id = v_id and receipt_hash = v_hash;", to: "from raventree.history where id = v_id;", also: None },
            Break { name: "lookup-ignores-the-receipt", function: "lookup", from: "from raventree.task where id = v_id and receipt_hash = v_hash;", to: "from raventree.task where id = v_id;", also: None },
        ],
    },
    Promise {
        id: "protocol:claim",
        says: "Claim never hands out a task before its start or after its end; `ready` counts what claim could take.",
        made_true_by: "`visible_at` (a generated column: start, or the end of the lease) and `expires_at > now()` in claim; the same two conditions in ready.",
        check: start_times_and_ready,
        breaks: &[
            Break { name: "claim-ignores-the-start", function: "claim", from: "where address = v_addr and visible_at <= now() and expires_at > now()", to: "where address = v_addr and coalesce(leased_until, '-infinity') <= now() and expires_at > now()", also: None },
            Break { name: "claim-ignores-the-end", function: "claim", from: "where address = v_addr and visible_at <= now() and expires_at > now()", to: "where address = v_addr and visible_at <= now()", also: None },
            Break { name: "ready-counts-the-overdue", function: "ready", from: "where address = v_addr and visible_at <= now() and expires_at > now();", to: "where address = v_addr and visible_at <= now();", also: None },
        ],
    },
    Promise {
        id: "protocol:hour",
        says: "A task lives more than zero and at most an hour after its start.",
        made_true_by: "The `lifetime` check on `task`, and `Lifetime` in the types.",
        check: one_hour,
        breaks: &[Break { name: "lifetime-unchecked", function: "", from: "else expires_at > not_before and expires_at - not_before <= interval '1 hour' end) not valid;", to: "else true end) not valid;", also: None }],
    },
    Promise {
        id: "protocol:send",
        says: "Sending the same task again is answered the same way; a different task with the same id is refused.",
        made_true_by: "`request_hash` (a hash of the request) compared in send; the unique id.",
        check: send_repeats,
        breaks: &[
            Break { name: "repeat-refused", function: "send@first", from: "if v_old.request_hash = v_hash then", to: "if false then", also: None },
            Break { name: "existing-is-part-of-the-request", function: "send", from: "_send_plain(r - 'existing')", to: "_send_plain(r)", also: None },
            Break { name: "different-task-taken-for-a-repeat", function: "send@first", from: "if v_old.request_hash = v_hash then", to: "if true then", also: None },
        ],
    },
    Promise {
        id: "exists",
        says: "A send that asks for what exists is told where the task is, never what it says.",
        made_true_by: "`_existing` builds its answer from state and times only; `SendResult::Exists` has no data field.",
        check: exists_never_shows_data,
        breaks: &[Break { name: "exists-shows-the-data", function: "_existing", from: "return jsonb_build_object('result', 'exists', 'yours', coalesce(t.receipt_hash = p_receipt, false),", to: "return jsonb_build_object('result', 'exists', 'data', t.data, 'yours', coalesce(t.receipt_hash = p_receipt, false),", also: None }],
    },
    Promise {
        id: "commits",
        says: "Sends and finishes from many clients commit in parallel: nothing in the store takes a lock that all of them wait for.",
        made_true_by: "There is no `NOTIFY`, no advisory lock and no trigger on the task tables beyond the rules; a waiting worker is woken by the service, and polls at most a second.",
        check: commits_do_not_queue_behind_each_other,
        breaks: &[Break {
            name: "a-notify-trigger-on-every-insert",
            function: "",
            from: "create or replace function raventree.ready(",
            to: "create function raventree._arrived() returns trigger language plpgsql as $$ begin perform pg_notify('raventree_arrival', new.address::text); return null; end $$;\ncreate trigger task_arrived after insert on raventree.task for each row execute function raventree._arrived();\ncreate or replace function raventree.ready(",
            also: None,
        }],
    },
    Promise {
        id: "look",
        says: "Peek, ready and recall change nothing: no claim, no lease, no attempt.",
        made_true_by: "All three are `stable` functions: Postgres refuses a write from them.",
        check: looking_changes_nothing,
        breaks: &[
            // Postgres refuses a write from a `stable` function: that is one lock; the other is the check itself
            Break { name: "peek-leases-but-is-stable", function: "peek", from: "  select count(*) into v_total from raventree.task where address = v_addr and expires_at > now();", to: "  update raventree.task set attempt = attempt + 1, leased_until = now() + interval '60 seconds' where address = v_addr and attempt = 0 and visible_at <= now();\n  select count(*) into v_total from raventree.task where address = v_addr and expires_at > now();", also: None },
            Break { name: "peek-leases-and-is-volatile", function: "peek", from: "language plpgsql stable as $$\ndeclare\n  v_addr  uuid := (r->>'address')::uuid;\n  v_limit int := least(greatest((r->>'limit')::bigint, 0), 200);", to: "language plpgsql as $$\ndeclare\n  v_addr  uuid := (r->>'address')::uuid;\n  v_limit int := least(greatest((r->>'limit')::bigint, 0), 200);", also: Some(("  select count(*) into v_total from raventree.task where address = v_addr and expires_at > now();", "  update raventree.task set attempt = attempt + 1, leased_until = now() + interval '60 seconds' where address = v_addr and attempt = 0 and visible_at <= now();\n  select count(*) into v_total from raventree.task where address = v_addr and expires_at > now();")) },
        ],
    },
];

fn run_check(schema: &str, check: Check) -> Result<(), String> {
    let db = Db::with(schema);
    // a check that panics on a broken store (an unexpected answer) counts as failing it
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| check(&db))) {
        Ok(r) => r,
        Err(p) => Err(p
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_else(|| "panicked".into())),
    }
}

#[test]
fn each_promise_holds_on_the_real_store_and_fails_on_each_way_of_breaking_it() {
    let real = full_schema();
    let mut survivors = vec![];
    let mut not_holding = vec![];
    for p in PROMISES {
        if let Err(why) = run_check(&real, p.check) {
            not_holding.push(format!("{}: {} ({})", p.id, p.says, why));
        }
        for b in p.breaks {
            let schema = broken(&real, b);
            assert_ne!(schema, real, "{}: the break changes nothing", b.name);
            match run_check(&schema, p.check) {
                Ok(()) => survivors.push(format!("{} / {}", p.id, b.name)),
                Err(why) => eprintln!("{:<12} {:<36} broken: {}", p.id, b.name, why),
            }
        }
    }
    assert!(not_holding.is_empty(), "promises that do not hold on the real store:\n{}", not_holding.join("\n"));
    assert!(survivors.is_empty(), "breakages the check did not notice (the check shows nothing about them):\n{}", survivors.join("\n"));
}

/// Read the numbered list under "What the store promises": each item must have a check whose id is `protocol:N` (or
/// `protocol:Na`, `protocol:Nb`, and so on, for an item that needs two) or be named in `NOT_YET`, which is the honest list of
/// promises made in the document that nothing makes true yet.
#[test]
fn every_promise_in_the_protocol_has_a_check() {
    let doc = include_str!("../../../PROTOCOL.md");
    let section = doc.split("## What the store promises").nth(1).expect("no promises section").split("\n## ").next().unwrap();
    let items: Vec<usize> = section.lines().filter_map(|l| l.split_once(". ").and_then(|(n, _)| n.trim().parse().ok())).collect();
    assert!(items.len() >= 6, "{items:?}");
    let mut uncovered = vec![];
    for n in &items {
        let tag = format!("protocol:{n}");
        let covered =
            PROMISES.iter().any(|p| p.id == tag || (p.id.starts_with(&tag) && p.id[tag.len()..].chars().all(|c| c.is_ascii_lowercase())));
        let said_not_yet = NOT_YET.iter().any(|(m, _)| m == n);
        let outside = OUTSIDE.iter().any(|(m, file, test)| m == n && file.contains(&format!("fn {test}")));
        if !covered && !said_not_yet && !outside {
            uncovered.push(*n);
        }
    }
    assert!(uncovered.is_empty(), "promises in PROTOCOL.md that nothing shows: {uncovered:?}");
    for p in PROMISES {
        assert!(!p.says.is_empty() && !p.made_true_by.is_empty());
        assert!(!p.breaks.is_empty() || p.id == "protocol:1", "{} has no breakage to show the check failing", p.id);
    }
}

/// Promise numbers that PROTOCOL.md makes and that nothing makes true yet, with why. Shrinks to nothing as they are built.
const NOT_YET: &[(usize, &str)] = &[];

/// Promises made true outside the store, each with the test file that shows it (and fails it when it is broken). The test reads
/// the file, so a promise cannot name a test that is not there.
const OUTSIDE: &[(usize, &str, &str)] =
    &[(7, include_str!("../../watch/tests/watch.rs"), "when_nothing_is_expiring_tasks_the_canary_does_not_come_back_and_it_is_said")];
