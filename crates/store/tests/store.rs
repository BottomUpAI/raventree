//! The six operations against a real Postgres. Needs RAVENTREE_TEST_DB, a connection string for a
//! superuser without dbname, e.g. "host=127.0.0.1 port=5432 user=postgres password=secret".
//! Each test makes its own database and drops it.

use postgres::{Client, NoTls};
use raventree_store::{full_schema, install, upgrade, Store, SCHEMA};
use raventree_types::*;
use serde_json::json;
use std::time::Duration;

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

fn claimed(r: ClaimResult) -> WorkerTask {
    match r {
        ClaimResult::Claimed { task } => task,
        other => panic!("expected a claim, got {other:?}"),
    }
}

fn finish(s: &mut Store, a: Address, k: &Secret, t: &WorkerTask, follow_ups: Vec<NewTask>) -> FinishResult {
    s.finish(&FinishReq {
        address: a,
        secret: k.clone(),
        id: t.id,
        attempt: t.attempt,
        result: Payload::new(json!({"ok": true})).unwrap(),
        follow_ups: FollowUps::new(follow_ups).unwrap(),
    })
    .unwrap()
}

fn lookup(s: &mut Store, t: &NewTask) -> LookupResult {
    s.lookup(&LookupReq { id: t.id, receipt: t.receipt.clone() }).unwrap()
}

fn count(c: &mut Client, table: &str) -> i64 {
    c.query_one(&format!("select count(*) from raventree.{table}"), &[]).unwrap().get(0)
}

#[test]
fn send_is_refused_loudly_and_repeats_are_harmless() {
    let db = Db::new();
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    assert!(matches!(s.send(&t).unwrap(), SendResult::Accepted { .. }));
    // The answer was lost, so the sender repeats the send unchanged.
    assert!(matches!(s.send(&t).unwrap(), SendResult::AlreadyAccepted { .. }));
    // Another task with the same id is not the same task.
    let mut other = task(a, a, Start::Now, 60);
    other.id = t.id;
    assert_eq!(s.send(&other).unwrap(), SendResult::Refused { reason: SendRefusal::IdTaken });
    // Unknown addresses.
    let ghost = Address::random();
    assert_eq!(s.send(&task(ghost, a, Start::Now, 60)).unwrap(), SendResult::Refused { reason: SendRefusal::UnknownAddress });
    assert_eq!(s.send(&task(a, ghost, Start::Now, 60)).unwrap(), SendResult::Refused { reason: SendRefusal::UnknownExpiryAddress });
    // A start in the past with a lifetime that has already run out.
    let past = Start::At(Timestamp::from_micros(Timestamp::local_now().micros() - 120_000_000).unwrap());
    assert_eq!(s.send(&task(a, a, past, 60)).unwrap(), SendResult::Refused { reason: SendRefusal::AlreadyExpired });
    // The store's own address is not for senders, and may not be named to be told of an expiry.
    s.issue(Address::DEAD_LETTER, &Secret::random()).unwrap();
    assert_eq!(
        s.send(&task(Address::DEAD_LETTER, a, Start::Now, 60)).unwrap(),
        SendResult::Refused { reason: SendRefusal::UnknownAddress }
    );
    assert_eq!(
        s.send(&task(a, Address::DEAD_LETTER, Start::Now, 60)).unwrap(),
        SendResult::Refused { reason: SendRefusal::UnknownExpiryAddress }
    );
    // A start more than a hundred years away.
    let far = Start::At(Timestamp::from_micros(MAX_TIMESTAMP_MICROS).unwrap());
    assert_eq!(s.send(&task(a, a, far, 60)).unwrap(), SendResult::Refused { reason: SendRefusal::StartTooFar });
    assert_eq!(count(&mut db.sql(), "task"), 1);
}

#[test]
fn many_sends_of_the_same_task_at_once_agree() {
    let db = Db::new();
    let (a, _) = address(&mut db.store());
    let t = task(a, a, Start::Now, 60);
    let answers: Vec<SendResult> = std::thread::scope(|sc| {
        let hs: Vec<_> = (0..12).map(|_| sc.spawn(|| db.store().send(&t).unwrap())).collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let accepted = answers.iter().filter(|r| matches!(r, SendResult::Accepted { .. })).count();
    let again = answers.iter().filter(|r| matches!(r, SendResult::AlreadyAccepted { .. })).count();
    assert_eq!((accepted, again), (1, 11), "{answers:?}");
    assert_eq!(count(&mut db.sql(), "task"), 1);
}

#[test]
fn a_repeat_of_a_send_is_still_answered_after_the_task_has_ended() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    s.send(&t).unwrap();
    let w = claimed(claim(&mut s, a, &k, 30));
    assert_eq!(finish(&mut s, a, &k, &w, vec![]), FinishResult::Finished);
    assert!(matches!(s.send(&t).unwrap(), SendResult::AlreadyAccepted { .. }));
    assert_eq!(count(&mut db.sql(), "task"), 0, "a repeated send must not bring a finished task back");
}

#[test]
fn claim_waits_for_the_start_time_and_needs_the_secret() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::In(Delay::new(2).unwrap()), 60);
    s.send(&t).unwrap();
    assert!(matches!(lookup(&mut s, &t), LookupResult::Scheduled { .. }));
    assert_eq!(claim(&mut s, a, &k, 30), ClaimResult::Empty);
    assert_eq!(claim(&mut s, a, &Secret::random(), 30), ClaimResult::BadSecret);
    assert_eq!(claim(&mut s, Address::random(), &k, 30), ClaimResult::BadSecret);
    std::thread::sleep(Duration::from_millis(2100));
    assert_eq!(lookup(&mut s, &t), LookupResult::Waiting);
    let w = claimed(claim(&mut s, a, &k, 30));
    assert_eq!(w.id, t.id);
    assert_eq!(w.attempt.get(), 1);
    // One waiting task goes to one worker.
    assert_eq!(claim(&mut s, a, &k, 30), ClaimResult::Empty);
    assert!(matches!(lookup(&mut s, &t), LookupResult::Claimed { .. }));
}

#[test]
fn a_worker_never_sees_the_expiry_address() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let (e, _) = address(&mut s);
    s.send(&task(a, e, Start::Now, 60)).unwrap();
    let mut c = db.sql();
    let raw: String = c
        .query_one(
            "select raventree.claim(jsonb_build_object('address', $1::text, 'secret', $2::text, 'lease', 30))::text",
            &[&a.to_string(), &k.to_hex()],
        )
        .unwrap()
        .get(0);
    assert!(raw.contains("claimed"));
    assert!(!raw.contains(&e.to_string()), "the claim answer names the expiry address: {raw}");
}

#[test]
fn a_missed_lease_frees_the_task_and_late_answers_are_refused() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    s.send(&t).unwrap();
    let first = claimed(claim(&mut s, a, &k, 1));
    let renew = |s: &mut Store, w: &WorkerTask, lease| {
        s.renew(&RenewReq { address: a, secret: k.clone(), id: w.id, attempt: w.attempt, lease: Lease::new(lease).unwrap() }).unwrap()
    };
    assert!(matches!(renew(&mut s, &first, 3), RenewResult::Renewed { .. }));
    // A renewal never shortens a lease.
    let RenewResult::Renewed { leased_until } = renew(&mut s, &first, 1) else { panic!() };
    assert!(leased_until.micros() > first.leased_until.micros() + 1_500_000);
    std::thread::sleep(Duration::from_millis(3200));
    // The lease ended: renewing and finishing are refused even before anyone else claims.
    assert_eq!(renew(&mut s, &first, 3), RenewResult::Late);
    assert_eq!(finish(&mut s, a, &k, &first, vec![]), FinishResult::Late);
    let second = claimed(claim(&mut s, a, &k, 30));
    assert_eq!(second.attempt.get(), 2);
    // The old attempt is refused by its number; the new one is accepted, then repeated harmlessly.
    assert_eq!(finish(&mut s, a, &k, &first, vec![]), FinishResult::Late);
    assert_eq!(finish(&mut s, a, &k, &second, vec![]), FinishResult::Finished);
    assert_eq!(finish(&mut s, a, &k, &second, vec![]), FinishResult::AlreadyFinished);
    assert_eq!(finish(&mut s, a, &k, &first, vec![]), FinishResult::Late);
    assert_eq!(lookup(&mut s, &t), LookupResult::Finished { result: Payload::new(json!({"ok": true})).unwrap() });
}

#[test]
fn finish_sends_follow_ups_in_the_same_transaction() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let (b, _) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    s.send(&t).unwrap();
    let w = claimed(claim(&mut s, a, &k, 30));
    // One bad follow-up refuses the whole finish; nothing is half done.
    let good = task(b, a, Start::Now, 60);
    let bad = task(Address::random(), a, Start::Now, 60);
    let r = finish(&mut s, a, &k, &w, vec![good.clone(), bad]);
    assert_eq!(r, FinishResult::FollowUpRefused { index: 1, reason: SendRefusal::UnknownAddress });
    let mut c = db.sql();
    assert_eq!(count(&mut c, "task"), 1);
    assert_eq!(count(&mut c, "history"), 0);
    assert_eq!(lookup(&mut s, &good), LookupResult::NotFound);
    // The good one alone goes through, and the follow-up exists the moment the task has ended.
    assert_eq!(finish(&mut s, a, &k, &w, vec![good.clone()]), FinishResult::Finished);
    assert_eq!(lookup(&mut s, &good), LookupResult::Waiting);
    assert_eq!(count(&mut c, "task"), 1);
    assert_eq!(count(&mut c, "history"), 1);
}

#[test]
fn expiry_moves_the_task_to_history_and_sends_one_notice() {
    let db = Db::new();
    let mut s = db.store();
    let (a, ak) = address(&mut s);
    let (e, ek) = address(&mut s);
    let t = task(a, e, Start::Now, 1);
    s.send(&t).unwrap();
    let w = claimed(claim(&mut s, a, &ak, 30));
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 });
    std::thread::sleep(Duration::from_millis(1100));
    // Due, but still leased: not claimable, not finishable.
    assert_eq!(claim(&mut s, a, &ak, 30), ClaimResult::Empty);
    assert_eq!(finish(&mut s, a, &ak, &w, vec![]), FinishResult::Late);
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 1 });
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 });
    let LookupResult::Expired { notice } = lookup(&mut s, &t) else { panic!() };
    // The expiry address collects the notice, which says what expired but not what it held.
    let n = claimed(claim(&mut s, e, &ek, 30));
    assert_eq!(n.id, notice);
    let body: Notice = serde_json::from_value(n.data.json().clone()).unwrap();
    assert_eq!(body, Notice { expired: t.id, address: a, attempts: 1 });
    assert_eq!(finish(&mut s, e, &ek, &n, vec![]), FinishResult::Finished);
    assert_eq!(finish(&mut s, a, &ak, &w, vec![]), FinishResult::Late);
}

#[test]
fn a_notice_has_no_end_and_is_never_made_into_a_dead_letter() {
    let db = Db::new();
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let (e, ek) = address(&mut s);
    s.send(&task(a, e, Start::Now, 1)).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    s.expire(100).unwrap();
    let mut c = db.sql();
    let ends: Vec<String> =
        c.query("select expires_at::text from raventree.task where kind = 'notice'", &[]).unwrap().iter().map(|r| r.get(0)).collect();
    assert_eq!(ends, vec!["infinity"]);
    // a day and more without a reader: time passes for it, and nothing happens
    // (nothing makes the notice end; the one thing time does is tell a person, once: one dead letter beside it, in the next test)
    c.batch_execute("set session_replication_role = replica; update raventree.task set not_before = not_before - interval '3 days' where kind = 'notice';").unwrap();
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 1 });
    let mut kinds: Vec<String> = c.query("select kind::text from raventree.task", &[]).unwrap().iter().map(|r| r.get(0)).collect();
    kinds.sort();
    assert_eq!(kinds, vec!["dead", "notice"]);
    let n = claimed(claim(&mut s, e, &ek, 3600));
    assert_eq!(n.expires_at, Expires::Never);
    assert_eq!(finish(&mut s, e, &ek, &n, vec![]), FinishResult::Finished);
}

/// Make a task that expires at once and is followed by its notice; returns the task's id, the notice's id and the address and secret the notice waits at.
fn expired_once(db: &Db, s: &mut Store) -> (TaskId, uuid::Uuid, Address, Secret) {
    let (a, _) = address(s);
    let (e, ek) = address(s);
    let t = task(a, e, Start::Now, 1);
    s.send(&t).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    let ExpireResult::Expired { count } = s.expire(100).unwrap();
    assert!(count >= 1);
    let notice: uuid::Uuid = db
        .sql()
        .query_one("select id from raventree.task where kind = 'notice' and data ->> 'expired' = $1", &[&t.id.uuid().to_string()])
        .unwrap()
        .get(0);
    (t.id, notice, e, ek)
}

/// The notice has been waiting for `hours` (its start is moved back: a test may switch triggers off; the store never does).
fn age_notice(db: &Db, notice: uuid::Uuid, minutes: i64) {
    db.sql()
        .batch_execute(&format!(
            "set session_replication_role = replica; update raventree.task set not_before = not_before - interval '{minutes} minutes' where id = '{notice}'; set session_replication_role = origin;"
        ))
        .unwrap();
}

#[test]
fn a_notice_unread_for_an_hour_makes_one_dead_letter_that_names_it_and_the_notice_stays() {
    let db = Db::new();
    let mut s = db.store();
    let dead_key = Secret::random();
    s.issue(Address::DEAD_LETTER, &dead_key).unwrap();
    let (task_id, notice, e, ek) = expired_once(&db, &mut s);
    let mut c = db.sql();
    // 59 minutes: nothing yet
    age_notice(&db, notice, 59);
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 });
    assert_eq!(count(&mut c, "task where kind = 'dead'"), 0);
    // past the hour: one dead letter, at the dead-letter address, that never ends
    age_notice(&db, notice, 2);
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 1 });
    // and not a second one, however often expiry runs
    for _ in 0..3 {
        assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 });
    }
    assert_eq!(count(&mut c, "task where kind = 'dead'"), 1);
    assert_eq!(count(&mut c, "notice_alarm where state = 'told'"), 1);
    let d = claimed(claim(&mut s, Address::DEAD_LETTER, &dead_key, 30));
    assert_eq!(d.expires_at, Expires::Never);
    let data = d.data.json();
    // the shape a letter of a lapsed notice had (`expired` is the notice, `address` where it waited, `attempts`), and the three fields that say what the notice was about
    assert_eq!(data["expired"], json!(notice.to_string()));
    assert_eq!(data["address"], json!(e.uuid().to_string()));
    assert_eq!(data["attempts"], json!(0));
    assert_eq!(data["task"], json!(task_id.uuid().to_string()));
    assert_eq!(data["task_attempts"], json!(0));
    assert!(data["task_address"].is_string());
    assert!(serde_json::from_value::<Notice>(data.clone()).is_ok(), "the letter is still readable as a notice's letter: {data}");
    // the notice itself stays: claimable by its reader, without an end, and finished by it
    let n = claimed(claim(&mut s, e, &ek, 3600));
    assert_eq!(n.id.uuid(), notice);
    assert_eq!(n.expires_at, Expires::Never);
    assert_eq!(finish(&mut s, e, &ek, &n, vec![]), FinishResult::Finished);
    // finished: still one letter, none more
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 });
    assert_eq!(count(&mut c, "task where kind = 'dead'"), 1);
}

#[test]
fn a_notice_read_in_time_makes_no_dead_letter() {
    let db = Db::new();
    let mut s = db.store();
    let (_, notice, e, ek) = expired_once(&db, &mut s);
    let n = claimed(claim(&mut s, e, &ek, 3600));
    assert_eq!(finish(&mut s, e, &ek, &n, vec![]), FinishResult::Finished);
    age_notice(&db, notice, 1000); // (its row is in history: nothing to age; this is the no-row case)
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 });
    assert_eq!(count(&mut db.sql(), "task where kind = 'dead'"), 0);
}

#[test]
fn two_services_expiring_at_once_make_one_dead_letter_each_notice_and_the_second_does_not_wait_for_the_first() {
    let db = Db::new();
    let mut s = db.store();
    let mut ids = vec![];
    for _ in 0..5 {
        ids.push(expired_once(&db, &mut s).1);
    }
    for n in &ids {
        age_notice(&db, *n, 120);
    }
    // the first service's expiry is open (it has made its letters and not committed); a second, started meanwhile, skips the locked notices and is not held up
    // (a statement timeout makes a wait a failure of the test and not a hang)
    let mut first = db.sql();
    first.batch_execute("begin").unwrap();
    let made: serde_json::Value = first.query_one("select raventree.expire(100)", &[]).unwrap().get(0);
    assert_eq!(made["count"], json!(5));
    let mut second = db.sql();
    second.batch_execute("set statement_timeout = '3s'").unwrap();
    let started = std::time::Instant::now();
    let r: serde_json::Value =
        second.query_one("select raventree.expire(100)", &[]).expect("the second expiry waited for the first").get(0);
    assert_eq!(r["count"], json!(0));
    assert!(started.elapsed() < Duration::from_secs(2), "the second expiry waited for the first: {:?}", started.elapsed());
    first.batch_execute("commit").unwrap();
    // and afterwards, from four services at once, nothing more
    let params = db.params.clone();
    let hs: Vec<_> = (0..4)
        .map(|_| {
            let params = params.clone();
            std::thread::spawn(move || {
                let mut s = Store::connect(&params).unwrap();
                let mut made = 0;
                for _ in 0..5 {
                    let ExpireResult::Expired { count } = s.expire(2).unwrap();
                    made += count;
                }
                made
            })
        })
        .collect();
    let more: u32 = hs.into_iter().map(|h| h.join().unwrap()).sum();
    assert_eq!(more, 0);
    let mut c = db.sql();
    assert_eq!(count(&mut c, "task where kind = 'dead'"), 5);
    assert_eq!(count(&mut c, "notice_alarm where state = 'told'"), 5);
}

#[test]
fn the_undo_of_step_eight_with_live_notices_keeps_them_and_step_eight_again_does_not_tell_twice() {
    let db = Db::new();
    let mut s = db.store();
    let (_, waiting, _, _) = expired_once(&db, &mut s);
    let (_, alarmed, _, _) = expired_once(&db, &mut s);
    age_notice(&db, alarmed, 120);
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 1 });
    age_notice(&db, waiting, 120);
    let mut c = db.sql();
    let before = count(&mut c, "task");
    c.batch_execute(include_str!("../src/steps/0008-undo.sql")).unwrap();
    c.batch_execute(include_str!("../src/steps/0008-undo.sql")).unwrap(); // twice
    let steps: Vec<i32> = c.query("select n from raventree.schema_step order by n", &[]).unwrap().iter().map(|r| r.get(0)).collect();
    assert_eq!(steps, vec![1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(count(&mut c, "task"), before, "the undo changed no row");
    // the old expire: the waiting notice is left alone, no letter is made of it
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 });
    assert_eq!(count(&mut c, "task where kind = 'notice'"), 2);
    // a notice made now has an hour again (the old behavior)
    let (_, fresh, _, _) = expired_once(&db, &mut s);
    let end: String = c.query_one("select expires_at::text from raventree.task where id = $1", &[&fresh]).unwrap().get(0);
    assert_ne!(end, "infinity");
    // step 8 again: the alarmed notice is not told a second time; the one that waited is
    assert_eq!(upgrade(&db.params).unwrap(), vec![8]);
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 1 });
    assert_eq!(count(&mut c, "task where kind = 'dead'"), 2);
    assert_eq!(count(&mut c, "notice_alarm where state = 'told'"), 2);
}

#[test]
fn a_notice_that_is_finished_leaves_no_pending_row_and_one_that_was_told_keeps_its_row() {
    let db = Db::new();
    let mut s = db.store();
    let (_, read, e, ek) = expired_once(&db, &mut s);
    let (_, told, e2, ek2) = expired_once(&db, &mut s);
    let mut c = db.sql();
    assert_eq!(count(&mut c, "notice_alarm where state = 'pending'"), 2, "a notice is pending from the moment it is made");
    age_notice(&db, told, 90);
    s.expire(100).unwrap();
    assert_eq!(count(&mut c, "notice_alarm where state = 'told'"), 1);
    // both notices are finished by their reader: the one that was never told of leaves no row, the one that was keeps its row (it is what says the letter was made)
    for (a, k) in [(e, &ek), (e2, &ek2)] {
        let n = claimed(claim(&mut s, a, k, 3600));
        assert_eq!(finish(&mut s, a, k, &n, vec![]), FinishResult::Finished);
    }
    assert_eq!(count(&mut c, "task where kind = 'notice'"), 0);
    s.expire(100).unwrap();
    let rows: Vec<(uuid::Uuid, String)> = c
        .query("select notice, state from raventree.notice_alarm order by state", &[])
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(rows.len(), 1, "{rows:?}: the notice that was never told of leaves no row");
    assert!(rows[0].1 == "told" && rows[0].0 == told && rows[0].0 != read, "{rows:?}: the told one keeps its own row");
}

#[test]
fn a_notice_with_an_end_that_a_call_began_before_the_step_made_is_not_made_a_dead_letter_when_its_end_comes() {
    let db = Db::new();
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let (e, ek) = address(&mut s);
    let t = task(a, e, Start::Now, 1);
    s.send(&t).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 1 });
    let mut c = db.sql();
    let (notice, data): (uuid::Uuid, serde_json::Value) = {
        let r = c.query_one("select id, data from raventree.task where kind = 'notice'", &[]).unwrap();
        (r.get(0), r.get(1))
    };
    // what step 7's function would have made: the same notice with an hour (made here as it was, and its end brought to now, as a test may)
    c.batch_execute(&format!(
        "set session_replication_role = replica; update raventree.task set not_before = now() - interval '10 minutes', expires_at = now() - interval '1 second' where id = '{notice}'; set session_replication_role = origin;"
    ))
    .unwrap();
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 1 });
    assert_eq!(count(&mut c, "task where kind = 'dead'"), 0, "a notice with an end that ran out was made a dead letter");
    let (new_id, new_end, new_data): (uuid::Uuid, String, serde_json::Value) = {
        let r = c.query_one("select id, expires_at::text, data from raventree.task where kind = 'notice'", &[]).unwrap();
        (r.get(0), r.get(1), r.get(2))
    };
    assert_ne!(new_id, notice);
    assert_eq!(new_end, "infinity");
    assert_eq!(new_data, data, "the new notice names the same task");
    let outcome: String = c.query_one("select outcome from raventree.history where id = $1", &[&notice]).unwrap().get(0);
    assert_eq!(outcome, "expired");
    let n = claimed(claim(&mut s, e, &ek, 30));
    assert_eq!(n.id.uuid(), new_id);
    assert_eq!(n.data.json(), &data);
    // one whose end has come after its whole hour (as a step-7 notice's does): made again with the same start, and so told of at once, once
    let t2 = task(a, e, Start::Now, 1);
    s.send(&t2).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    s.expire(100).unwrap();
    let old: uuid::Uuid = c
        .query_one("select id from raventree.task where kind = 'notice' and data ->> 'expired' = $1", &[&t2.id.uuid().to_string()])
        .unwrap()
        .get(0);
    c.batch_execute(&format!(
        "set session_replication_role = replica; update raventree.task set not_before = now() - interval '1 hour 1 second', expires_at = now() - interval '1 second' where id = '{old}'; set session_replication_role = origin;"
    ))
    .unwrap();
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 2 }, "the notice made again, and its letter");
    assert_eq!(count(&mut c, "task where kind = 'dead'"), 1);
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 });
    let letter: serde_json::Value = c.query_one("select data from raventree.task where kind = 'dead'", &[]).unwrap().get(0);
    let again: uuid::Uuid = c
        .query_one("select id from raventree.task where kind = 'notice' and data ->> 'expired' = $1", &[&t2.id.uuid().to_string()])
        .unwrap()
        .get(0);
    assert_eq!(letter["expired"], json!(again.to_string()));
    assert_eq!(letter["task"], json!(t2.id.uuid().to_string()));
}

#[test]
fn a_notice_made_before_step_eight_loses_its_end_at_the_step_and_does_not_lapse() {
    let db = Db::with(&{
        let mut old = raventree_store::SCHEMA.to_string();
        for (n, sql) in raventree_store::STEPS.iter().filter(|(n, _)| *n < 8) {
            let _ = n;
            old.push('\n');
            old.push_str(sql);
        }
        old
    });
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let (e, ek) = address(&mut s);
    s.send(&task(a, e, Start::Now, 1)).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    s.expire(100).unwrap();
    let mut c = db.sql();
    let ends: Vec<String> =
        c.query("select expires_at::text from raventree.task where kind = 'notice'", &[]).unwrap().iter().map(|r| r.get(0)).collect();
    assert_ne!(ends, vec!["infinity"], "step 7 gave the notice an hour");
    // the notice has already waited three hours by the time the step is applied (its start and its end both moved back: the rule of step 7 is kept, and the end is in the past)
    c.batch_execute("set session_replication_role = replica; update raventree.task set not_before = not_before - interval '3 hours', expires_at = expires_at - interval '3 hours' where kind = 'notice'; set session_replication_role = origin;").unwrap();
    assert_eq!(upgrade(&db.params).unwrap(), vec![8]);
    let ends: Vec<String> =
        c.query("select expires_at::text from raventree.task where kind = 'notice'", &[]).unwrap().iter().map(|r| r.get(0)).collect();
    assert_eq!(ends, vec!["infinity"]);
    // (the notice has waited three hours already: a person is told, once, and the notice stays)
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 1 });
    assert_eq!(s.expire(100).unwrap(), ExpireResult::Expired { count: 0 });
    assert_eq!(count(&mut c, "task where kind = 'dead'"), 1);
    let n = claimed(claim(&mut s, e, &ek, 30));
    assert_eq!(n.expires_at, Expires::Never);
}

#[test]
fn lookup_answers_only_the_sender() {
    let db = Db::new();
    let mut s = db.store();
    let (a, _) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    s.send(&t).unwrap();
    assert_eq!(lookup(&mut s, &t), LookupResult::Waiting);
    // Knowing the id is not enough, and neither is the address's secret.
    let stranger = LookupReq { id: t.id, receipt: Receipt::random() };
    assert_eq!(s.lookup(&stranger).unwrap(), LookupResult::NotFound);
}

#[test]
fn no_secret_is_stored_in_the_clear() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    s.send(&t).unwrap();
    let mut c = db.sql();
    let hex = [k.to_hex(), t.receipt.to_hex()];
    for table in ["address", "task", "history"] {
        let dump: String =
            c.query_one(&format!("select coalesce(string_agg(x::text, ' '), '') from raventree.{table} x"), &[]).unwrap().get(0);
        let raw: Vec<String> = c
            .query(&format!("select encode(secret_hash, 'hex') from raventree.address where '{table}' = 'address'"), &[])
            .unwrap()
            .iter()
            .filter_map(|r| r.get(0))
            .collect();
        for h in &hex {
            assert!(!dump.contains(h.as_str()), "a secret is stored in {table}");
            assert!(!raw.contains(h), "a secret is stored as its own hash in {table}");
        }
    }
}

#[test]
fn the_database_refuses_what_the_functions_must_never_do() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 60);
    s.send(&t).unwrap();
    let w = claimed(claim(&mut s, a, &k, 30));
    finish(&mut s, a, &k, &w, vec![]);
    let mut c = db.sql();
    // Each must be refused for the reason named, not for a typo.
    let fails = |c: &mut Client, sql: &str, why: &str| {
        let e = format!("{:?}", c.batch_execute(sql).expect_err(sql));
        assert!(e.contains(why), "{sql}: expected {why:?} in {e}");
        true
    };
    // Leaving the table without a record.
    c.batch_execute(
        "insert into raventree.task (id, address, not_before, expires_at, expiry_address, data, receipt_hash, request_hash)
        select gen_random_uuid(), id, now(), now() + interval '1 min', id, '{}', sha256('a'), sha256('b') from raventree.address limit 1",
    )
    .unwrap();
    assert!(fails(&mut c, "delete from raventree.task", "without a record"));
    // Live and ended at once.
    assert!(fails(
        &mut c,
        &format!(
            "insert into raventree.task (id, address, not_before, expires_at, expiry_address, data, receipt_hash, request_hash)
        select '{}', address, now(), now() + interval '1 min', expiry_address, data, receipt_hash, request_hash from raventree.history",
            t.id
        ),
        "already in history"
    ));
    // Ended twice, edited, or ended in the wrong way.
    assert!(fails(&mut c, "update raventree.history set attempt = 9", "not edited"));
    assert!(fails(&mut c, "update raventree.history set outcome = 'expired'", "not edited"));
    assert!(fails(&mut c, "insert into raventree.history select * from raventree.history", "history_pkey"));
    // Too long a life, or a start moved after it was sent.
    assert!(fails(&mut c, "update raventree.task set expires_at = expires_at + interval '2 hours'", "only its attempt"));
    assert!(fails(&mut c, "update raventree.task set not_before = now() + interval '1 day'", "only its attempt"));
    assert!(fails(&mut c, "update raventree.task set attempt = attempt + 5", "only its attempt"));
    assert!(fails(
        &mut c,
        "alter table raventree.task disable trigger task_update; update raventree.task set leased_until = null, attempt = 3",
        "leased"
    ));
}

#[test]
fn a_lease_never_outlives_its_task() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    // Two seconds to live, an hour's lease asked for: claim and renew both stop at the task's end.
    let t = task(a, a, Start::Now, 2);
    let RenewSetup { sent_expires } = RenewSetup::send(&mut s, &t);
    let w = claimed(claim(&mut s, a, &k, 3600));
    assert_eq!(w.leased_until.micros(), sent_expires, "claim: the lease ends when the task does");
    let RenewResult::Renewed { leased_until } =
        s.renew(&RenewReq { address: a, secret: k.clone(), id: w.id, attempt: w.attempt, lease: Lease::new(3600).unwrap() }).unwrap()
    else {
        panic!()
    };
    assert_eq!(leased_until.micros(), sent_expires, "renew: the lease ends when the task does");
    // A short lease is still short, and a renewal still never shortens.
    let t2 = task(a, a, Start::Now, 60);
    s.send(&t2).unwrap();
    let w2 = claimed(claim(&mut s, a, &k, 5));
    let RenewResult::Renewed { leased_until: l2 } =
        s.renew(&RenewReq { address: a, secret: k.clone(), id: w2.id, attempt: w2.attempt, lease: Lease::new(1).unwrap() }).unwrap()
    else {
        panic!()
    };
    assert_eq!(l2.micros(), w2.leased_until.micros());
    assert!(l2.micros() < sent_expires + 60_000_000);
    // After the end the task is expired, not held: a late finish is refused, and the notice goes out.
    std::thread::sleep(Duration::from_millis(2300));
    assert_eq!(finish(&mut s, a, &k, &w, vec![]), FinishResult::Late);
    assert_eq!(s.expire(10).unwrap(), ExpireResult::Expired { count: 1 });
    assert!(matches!(lookup(&mut s, &t), LookupResult::Expired { .. }));
}

struct RenewSetup {
    sent_expires: i64,
}
impl RenewSetup {
    fn send(s: &mut Store, t: &NewTask) -> RenewSetup {
        let SendResult::Accepted { expires_at, .. } = s.send(t).unwrap() else { panic!() };
        RenewSetup { sent_expires: expires_at.micros() }
    }
}

fn raventree_now_micros(db: &Db) -> i64 {
    db.sql().query_one("select (extract(epoch from now()) * 1000000)::bigint", &[]).unwrap().get(0)
}

#[test]
fn a_database_from_before_the_step_is_brought_up_to_date_by_upgrade() {
    let db = Db::new();
    // Rebuild the first version: drop and install the bare first schema.
    let mut c = db.sql();
    c.batch_execute("drop schema raventree cascade").unwrap();
    install(&db.params, SCHEMA).unwrap();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let t = task(a, a, Start::Now, 10);
    s.send(&t).unwrap();
    let old = claimed(claim(&mut s, a, &k, 3600));
    assert!(old.leased_until.micros() > raventree_now_micros(&db) + 3_000_000_000, "the first version hands out the hour");
    drop(s);
    assert_eq!(upgrade(&db.params).unwrap(), vec![2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(upgrade(&db.params).unwrap(), Vec::<i32>::new(), "a second run has nothing to do");
    let mut s = db.store();
    let t = task(a, a, Start::Now, 10);
    s.send(&t).unwrap();
    // the task held before the upgrade keeps its lease (nothing is taken back); the next claim is clamped
    let w = claimed(claim(&mut s, a, &k, 3600));
    assert!(w.leased_until.micros() < raventree_now_micros(&db) + 11_000_000);
    let steps: Vec<i32> = db.sql().query("select n from raventree.schema_step order by n", &[]).unwrap().iter().map(|r| r.get(0)).collect();
    assert_eq!(steps, vec![1, 2, 3, 4, 5, 6, 7, 8]);
}

#[test]
fn the_undo_of_step_two_puts_the_first_version_back() {
    let db = Db::new();
    db.sql().batch_execute(include_str!("../src/steps/0003-undo.sql")).unwrap(); // undone in reverse order
    db.sql().batch_execute(include_str!("../src/steps/0002-undo.sql")).unwrap();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    s.send(&task(a, a, Start::Now, 10)).unwrap();
    let w = claimed(claim(&mut s, a, &k, 3600));
    assert!(w.leased_until.micros() > raventree_now_micros(&db) + 3_000_000_000);
    let steps: Vec<i32> = db.sql().query("select n from raventree.schema_step order by n", &[]).unwrap().iter().map(|r| r.get(0)).collect();
    assert_eq!(steps, vec![1, 4, 5, 6, 7, 8]);
    // and the step goes on again, cleanly
    db.sql().batch_execute(include_str!("../src/steps/0002-lease-within-life.sql")).unwrap();
    db.sql().batch_execute(include_str!("../src/steps/0003-renew-within-life.sql")).unwrap();
}

#[test]
fn a_renewal_never_returns_a_lease_past_the_tasks_end_even_one_given_before_step_two() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    s.send(&task(a, a, Start::Now, 60)).unwrap();
    let w = claimed(claim(&mut s, a, &k, 30));
    // the lease as step 1 would have handed it out: far past the task's end
    db.sql().batch_execute("update raventree.task set leased_until = expires_at + interval '50 minutes'").unwrap();
    let r = s.renew(&RenewReq { address: a, secret: k.clone(), id: w.id, attempt: w.attempt, lease: Lease::new(30).unwrap() }).unwrap();
    match (r, w.expires_at) {
        (RenewResult::Renewed { leased_until }, Expires::At(ends)) => {
            assert!(leased_until <= ends, "renewed to {leased_until:?}, past the task's end {ends:?}")
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn the_undo_of_step_three_puts_step_twos_renew_back() {
    let db = Db::new();
    db.sql().batch_execute(include_str!("../src/steps/0003-undo.sql")).unwrap();
    let steps: Vec<i32> = db.sql().query("select n from raventree.schema_step order by n", &[]).unwrap().iter().map(|r| r.get(0)).collect();
    assert_eq!(steps, vec![1, 2, 4, 5, 6, 7, 8]);
    db.sql().batch_execute(include_str!("../src/steps/0003-renew-within-life.sql")).unwrap();
}

// ---- steps 4 to 6 ------------------------------------------------------------------------------------------------

fn steps_present(db: &Db) -> Vec<i32> {
    db.sql().query("select n from raventree.schema_step order by n", &[]).unwrap().iter().map(|r| r.get(0)).collect()
}

#[test]
fn a_send_that_asks_for_the_existing_task_is_told_where_it_is_and_changes_nothing() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let mut t = task(a, a, Start::In(Delay::new(3600).unwrap()), 60);
    t.existing = Some(Existing::Return);
    assert!(matches!(s.send(&t).unwrap(), SendResult::Accepted { .. }));
    // the very same request: as before
    assert!(matches!(s.send(&t).unwrap(), SendResult::AlreadyAccepted { .. }));
    // the same id with other words, and no `existing`: refused, as before
    let mut other = t.clone();
    other.existing = None;
    other.data = Payload::new(json!({"n": 2})).unwrap();
    assert_eq!(s.send(&other).unwrap(), SendResult::Refused { reason: SendRefusal::IdTaken });
    // the same id with other words, asking: told where it is, and that it is the sender's own
    other.existing = Some(Existing::Return);
    match s.send(&other).unwrap() {
        SendResult::Exists { state: TaskState::Scheduled, yours: true, .. } => {}
        a => panic!("{a:?}"),
    }
    // someone else's receipt: told where, and that it is not theirs
    other.receipt = Receipt::random();
    assert!(matches!(s.send(&other).unwrap(), SendResult::Exists { state: TaskState::Scheduled, yours: false, .. }));
    // the task is what the first send made it
    let n: i64 = db.sql().query_one("select count(*) from raventree.task where data = '{\"n\": 1}'", &[]).unwrap().get(0);
    assert_eq!(n, 1);
    // waiting, claimed, finished, expired
    let mut t2 = task(a, a, Start::Now, 60);
    t2.existing = Some(Existing::Return);
    s.send(&t2).unwrap();
    let mut o2 = t2.clone();
    o2.data = Payload::new(json!({"n": 3})).unwrap();
    assert!(matches!(s.send(&o2).unwrap(), SendResult::Exists { state: TaskState::Waiting, .. }));
    let w = claimed(claim(&mut s, a, &k, 30));
    assert!(matches!(s.send(&o2).unwrap(), SendResult::Exists { state: TaskState::Claimed, .. }));
    finish(&mut s, a, &k, &w, vec![]);
    assert!(matches!(s.send(&o2).unwrap(), SendResult::Exists { state: TaskState::Finished, yours: true, .. }));
    let mut t3 = task(a, a, Start::Now, 1);
    t3.existing = Some(Existing::Return);
    s.send(&t3).unwrap();
    std::thread::sleep(Duration::from_millis(1300));
    s.expire(10).unwrap();
    let mut o3 = t3.clone();
    o3.data = Payload::new(json!({"n": 4})).unwrap();
    assert!(matches!(s.send(&o3).unwrap(), SendResult::Exists { state: TaskState::Expired, .. }));
    // an id nobody has used is not "existing": it is simply accepted
    let mut fresh = task(a, a, Start::Now, 60);
    fresh.existing = Some(Existing::Return);
    assert!(matches!(s.send(&fresh).unwrap(), SendResult::Accepted { .. }));
    // a follow-up is a plain send: it may not ask (the types refuse it before the database is asked)
    let mut again = t2.clone();
    again.existing = Some(Existing::Return);
    assert!(FollowUps::new(vec![again]).is_err());
}

#[test]
fn peek_shows_what_waits_and_claims_nothing() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let (b, _) = address(&mut s);
    let now = task(a, b, Start::Now, 60);
    let later = task(a, b, Start::In(Delay::new(3600).unwrap()), 60);
    let elsewhere = task(b, b, Start::Now, 60);
    for t in [&now, &later, &elsewhere] {
        s.send(t).unwrap();
    }
    let peek = |s: &mut Store, secret: &Secret, limit: u32| s.peek(&PeekReq { address: a, secret: secret.clone(), limit }).unwrap();
    match peek(&mut s, &k, 10) {
        PeekResult::Tasks { tasks, total } => {
            assert_eq!(total, 2);
            assert_eq!(tasks.len(), 2);
            assert_eq!((tasks[0].id, tasks[0].state), (now.id, TaskState::Waiting));
            assert_eq!((tasks[1].id, tasks[1].state), (later.id, TaskState::Scheduled));
            assert_eq!(tasks[0].data, now.data);
            assert!(tasks.iter().all(|t| t.attempt == 0 && t.leased_until.is_none() && t.kind == "task"));
        }
        other => panic!("{other:?}"),
    }
    // looking twice changes nothing: the first claim is still attempt 1
    peek(&mut s, &k, 10);
    let w = claimed(claim(&mut s, a, &k, 30));
    assert_eq!((w.id, w.attempt.get()), (now.id, 1));
    match peek(&mut s, &k, 1) {
        PeekResult::Tasks { tasks, total } => {
            assert_eq!((tasks.len(), total), (1, 2), "the limit cuts the list and not the total");
            assert_eq!((tasks[0].state, tasks[0].attempt), (TaskState::Claimed, 1));
        }
        other => panic!("{other:?}"),
    }
    // the biggest limit a caller can ask for is capped, not refused; none asks for none
    match peek(&mut s, &k, u32::MAX) {
        PeekResult::Tasks { tasks, .. } => assert_eq!(tasks.len(), 2),
        other => panic!("{other:?}"),
    }
    match peek(&mut s, &k, 0) {
        PeekResult::Tasks { tasks, total } => assert_eq!((tasks.len(), total), (0, 2)),
        other => panic!("{other:?}"),
    }
    // a task past its deadline that the sweep has not yet moved is not listed or counted, as claim would not take it
    let brief = task(a, b, Start::Now, 1);
    s.send(&brief).unwrap();
    assert!(matches!(peek(&mut s, &k, 10), PeekResult::Tasks { total: 3, .. }));
    std::thread::sleep(std::time::Duration::from_millis(1300));
    match peek(&mut s, &k, 10) {
        PeekResult::Tasks { tasks, total } => assert_eq!((tasks.len(), total), (2, 2)),
        other => panic!("{other:?}"),
    }
    // the wrong secret sees nothing, and the text of the task never holds the expiry address
    assert_eq!(peek(&mut s, &Secret::random(), 10), PeekResult::BadSecret);
    let text = serde_json::to_string(&peek(&mut s, &k, 10)).unwrap();
    assert!(!text.contains(&b.uuid().to_string()));
}

#[test]
fn ready_says_how_many_can_be_claimed_and_when_the_next_can() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let ready = |s: &mut Store, secret: &Secret| s.ready(&ReadyReq { address: a, secret: secret.clone() }).unwrap();
    assert_eq!(ready(&mut s, &k), ReadyResult::Ready { ready: 0, next_at: None, next_in: None });
    assert_eq!(ready(&mut s, &Secret::random()), ReadyResult::BadSecret);
    s.send(&task(a, a, Start::In(Delay::new(120).unwrap()), 60)).unwrap();
    match ready(&mut s, &k) {
        ReadyResult::Ready { ready: 0, next_at: Some(_), next_in: Some(n) } => assert!((100_000_000..=120_000_000).contains(&n), "{n}"),
        other => panic!("{other:?}"),
    }
    s.send(&task(a, a, Start::Now, 60)).unwrap();
    assert!(matches!(ready(&mut s, &k), ReadyResult::Ready { ready: 1, .. }));
    // a lease that ends before the task does is a moment to come back; one that ends with it is not
    let w = claimed(claim(&mut s, a, &k, 30));
    match ready(&mut s, &k) {
        ReadyResult::Ready { ready: 0, next_in: Some(n), .. } => {
            assert!(n < 40_000_000, "the lease, not the later task, is the nearest: {n}")
        }
        other => panic!("{other:?}"),
    }
    db.sql().batch_execute(&format!("update raventree.task set leased_until = expires_at where id = '{}'", w.id)).unwrap();
    match ready(&mut s, &k) {
        ReadyResult::Ready { ready: 0, next_in: Some(n), .. } => {
            assert!(n > 100_000_000, "a lease that ends with its task is no moment to come back: {n}")
        }
        other => panic!("{other:?}"),
    }
    db.sql()
        .batch_execute(&format!("update raventree.task set leased_until = now() + interval '5 seconds' where id = '{}'", w.id))
        .unwrap();
    match ready(&mut s, &k) {
        ReadyResult::Ready { ready: 0, next_in: Some(n), .. } => assert!((1_000_000..=5_000_000).contains(&n), "{n}"),
        other => panic!("{other:?}"),
    }
    // an expiry notice is a task at the expiry address, and `ready` counts it
    let (b, _) = address(&mut s);
    s.send(&task(b, a, Start::Now, 1)).unwrap();
    std::thread::sleep(Duration::from_millis(1300));
    s.expire(10).unwrap();
    assert!(matches!(ready(&mut s, &k), ReadyResult::Ready { ready: 1, .. }));
}

#[test]
fn the_undo_of_steps_four_to_six_puts_the_older_functions_back_and_the_steps_go_on_again() {
    let db = Db::new();
    for undo in [
        include_str!("../src/steps/0007-undo.sql"),
        include_str!("../src/steps/0006-undo.sql"),
        include_str!("../src/steps/0005-undo.sql"),
        include_str!("../src/steps/0004-undo.sql"),
    ] {
        db.sql().batch_execute(undo).unwrap();
    }
    assert_eq!(steps_present(&db), vec![1, 2, 3, 8]);
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let mut t = task(a, a, Start::Now, 60);
    s.send(&t).unwrap();
    t.data = Payload::new(json!({"n": 2})).unwrap();
    assert_eq!(s.send(&t).unwrap(), SendResult::Refused { reason: SendRefusal::IdTaken }, "step 1's send again");
    t.existing = Some(Existing::Return);
    assert!(matches!(s.send(&t), Err(raventree_store::Error::Refused(m)) if m.contains("step 4")), "asking needs step 4");
    assert!(s.peek(&PeekReq { address: a, secret: k.clone(), limit: 5 }).is_err(), "there is no peek");
    drop(s);
    assert_eq!(upgrade(&db.params).unwrap(), vec![4, 5, 6, 7]);
    // each step is safe to run twice
    for step in [
        include_str!("../src/steps/0004-send-existing.sql"),
        include_str!("../src/steps/0005-peek.sql"),
        include_str!("../src/steps/0006-ready.sql"),
        include_str!("../src/steps/0007-recall.sql"),
    ] {
        db.sql().batch_execute(step).unwrap();
    }
    let mut s = db.store();
    assert!(matches!(s.send(&t).unwrap(), SendResult::Exists { .. }));
}

#[test]
fn recall_gives_the_sender_its_task_back_in_every_state_and_nobody_else() {
    let db = Db::new();
    let mut s = db.store();
    let (a, k) = address(&mut s);
    let recall = |s: &mut Store, t: &NewTask| s.recall(&LookupReq { id: t.id, receipt: t.receipt.clone() }).unwrap();
    let t = task(a, a, Start::In(Delay::new(3600).unwrap()), 60);
    s.send(&t).unwrap();
    match recall(&mut s, &t) {
        RecallResult::Recalled { state: TaskState::Scheduled, data, attempts: 0, finished_with: None, notice: None } => {
            assert_eq!(data, t.data)
        }
        other => panic!("{other:?}"),
    }
    let mut stranger = t.clone();
    stranger.receipt = Receipt::random();
    assert_eq!(recall(&mut s, &stranger), RecallResult::NotFound);
    let done = task(a, a, Start::Now, 60);
    s.send(&done).unwrap();
    let w = claimed(claim(&mut s, a, &k, 30));
    assert!(matches!(recall(&mut s, &done), RecallResult::Recalled { state: TaskState::Claimed, attempts: 1, .. }));
    let fin = FinishReq {
        address: a,
        secret: k.clone(),
        id: w.id,
        attempt: w.attempt,
        result: Payload::new(json!({"ok": true})).unwrap(),
        follow_ups: FollowUps::default(),
    };
    assert_eq!(s.finish(&fin).unwrap(), FinishResult::Finished);
    match recall(&mut s, &done) {
        RecallResult::Recalled { state: TaskState::Finished, data, finished_with: Some(f), .. } => {
            assert_eq!(data, done.data);
            assert_eq!(f.json(), &json!({"ok": true}));
        }
        other => panic!("{other:?}"),
    }
    // an expired task is read back too, with its notice: what lets a reader of notices know what expired
    let gone = task(a, a, Start::Now, 1);
    s.send(&gone).unwrap();
    std::thread::sleep(Duration::from_millis(1300));
    s.expire(10).unwrap();
    match recall(&mut s, &gone) {
        RecallResult::Recalled { state: TaskState::Expired, data, notice: Some(_), .. } => assert_eq!(data, gone.data),
        other => panic!("{other:?}"),
    }
}
