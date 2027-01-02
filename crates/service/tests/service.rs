//! The service as a process, driven through the client. Needs RAVENTREE_TEST_DB (see the store tests).

use postgres::{Client as Pg, NoTls};
use raventree_client::{Client, Error};
use raventree_store::{full_schema, install};
use raventree_types::*;
use serde_json::json;
use std::io::{Read, Write};
use std::process::{Child, Command};
use std::time::Duration;

struct Rig {
    admin: String,
    db: String,
    child: Child,
    addr: String,
}

impl Rig {
    fn start() -> Rig {
        Rig::start_with(&full_schema())
    }
    fn start_with(schema: &str) -> Rig {
        let admin = std::env::var("RAVENTREE_TEST_DB").expect("set RAVENTREE_TEST_DB (see crates/store/tests/store.rs)");
        let db = format!("rv_{}", TaskId::random().uuid().simple());
        Pg::connect(&format!("{admin} dbname=postgres"), NoTls).unwrap().batch_execute(&format!("create database {db}")).unwrap();
        let params = format!("{admin} dbname={db}");
        install(&params, schema).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let addr = format!("127.0.0.1:{port}");
        let token = std::env::temp_dir().join(format!("{db}.token"));
        std::fs::write(&token, "test-admin-token\n").unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_raventree-service"))
            .args(["--listen", &addr, "--db", &params, "--admin-token-file", token.to_str().unwrap(), "--threads", "4"])
            .spawn()
            .unwrap();
        let rig = Rig { admin, db, child, addr };
        for _ in 0..100 {
            if std::net::TcpStream::connect(&rig.addr).is_ok() {
                return rig;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("the service did not start");
    }
    fn client(&self) -> Client {
        Client::new(vec![self.addr.clone()], Duration::from_secs(5))
    }
    fn raw(&self, request: &str) -> String {
        let mut s = std::net::TcpStream::connect(&self.addr).unwrap();
        s.write_all(request.as_bytes()).unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).unwrap();
        out
    }
}
impl Drop for Rig {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(std::env::temp_dir().join(format!("{}.token", self.db)));
        if let Ok(mut c) = Pg::connect(&format!("{} dbname=postgres", self.admin), NoTls) {
            let _ = c.batch_execute(&format!("drop database {} with (force)", self.db));
        }
    }
}

fn task(to: Address, expiry: Address, lifetime: u32) -> NewTask {
    NewTask {
        id: TaskId::random(),
        address: to,
        start: Start::Now,
        lifetime: Lifetime::new(lifetime).unwrap(),
        expiry_address: expiry,
        data: Payload::new(json!({"hello": "world"})).unwrap(),
        receipt: Receipt::random(),
        existing: None,
    }
}

#[test]
fn the_whole_road_through_the_service() {
    let rig = Rig::start();
    let c = rig.client();
    let a = c.issue("test-admin-token", None).unwrap();
    let t = task(a.address, a.address, 60);
    assert!(matches!(c.send(&t).unwrap(), SendResult::Accepted { .. }));
    assert!(matches!(c.send(&t).unwrap(), SendResult::AlreadyAccepted { .. }));
    let claim = ClaimReq { address: a.address, secret: a.secret.clone(), lease: Lease::new(30).unwrap() };
    let ClaimResult::Claimed { task: w } = c.claim(&claim).unwrap() else { panic!("nothing to claim") };
    assert_eq!(w.data, t.data);
    let fin = FinishReq {
        address: a.address,
        secret: a.secret.clone(),
        id: w.id,
        attempt: w.attempt,
        result: Payload::empty(),
        follow_ups: FollowUps::default(),
    };
    assert_eq!(c.finish(&fin).unwrap(), FinishResult::Finished);
    assert_eq!(c.finish(&fin).unwrap(), FinishResult::AlreadyFinished);
    let seen = c.lookup(&LookupReq { id: t.id, receipt: t.receipt.clone() }).unwrap();
    assert!(matches!(seen, LookupResult::Finished { .. }));
}

#[test]
fn the_service_expires_tasks_by_itself() {
    let rig = Rig::start();
    let c = rig.client();
    let (a, e) = (c.issue("test-admin-token", None).unwrap(), c.issue("test-admin-token", None).unwrap());
    let t = task(a.address, e.address, 1);
    c.send(&t).unwrap();
    let claim = ClaimReq { address: e.address, secret: e.secret.clone(), lease: Lease::new(30).unwrap() };
    for _ in 0..60 {
        if let ClaimResult::Claimed { task } = c.claim(&claim).unwrap() {
            let n: Notice = serde_json::from_value(task.data.json().clone()).unwrap();
            assert_eq!(n.expired, t.id);
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("no notice arrived within six seconds");
}

#[test]
fn the_service_refuses_what_it_should() {
    let rig = Rig::start();
    let c = rig.client();
    // Not the operator.
    assert!(matches!(c.issue("wrong", None), Err(Error::Refused(m)) if m.starts_with("403")));
    // A claim with the wrong secret is an answer, not a crash.
    let a = c.issue("test-admin-token", None).unwrap();
    let bad = ClaimReq { address: a.address, secret: Secret::random(), lease: Lease::new(30).unwrap() };
    assert_eq!(c.claim(&bad).unwrap(), ClaimResult::BadSecret);
    // What the types forbid never reaches the database.
    let body = |b: &str| format!("POST /v1/send HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}", b.len());
    let long = json!({"id": TaskId::random(), "address": a.address, "start": "now", "lifetime": 7200,
        "expiry_address": a.address, "data": {}, "receipt": Receipt::random()});
    assert!(rig.raw(&body(&long.to_string())).starts_with("HTTP/1.1 400"));
    let big = json!({"id": TaskId::random(), "address": a.address, "start": "now", "lifetime": 60,
        "expiry_address": a.address, "data": {"x": "y".repeat(70_000)}, "receipt": Receipt::random()});
    assert!(rig.raw(&body(&big.to_string())).starts_with("HTTP/1.1 400"));
    assert!(rig.raw(&body("not json")).starts_with("HTTP/1.1 400"));
    assert!(rig.raw("GET /v1/nothing HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").starts_with("HTTP/1.1 404"));
    assert!(rig.raw("GET /v1/health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").starts_with("HTTP/1.1 200"));
}

#[test]
fn clients_that_hang_cannot_take_the_service_with_them() {
    let rig = Rig::start(); // four database threads
                            // Many more half-sent requests than there are threads: each promises a body and sends none.
    let hung: Vec<_> = (0..40)
        .map(|_| {
            let mut s = std::net::TcpStream::connect(&rig.addr).unwrap();
            s.write_all(b"POST /v1/lookup HTTP/1.1\r\nHost: x\r\nContent-Length: 100000\r\n\r\n{").unwrap();
            s
        })
        .collect();
    let started = std::time::Instant::now();
    assert!(rig.raw("GET /v1/health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").starts_with("HTTP/1.1 200"));
    assert!(started.elapsed() < Duration::from_secs(2), "health took {:?} with hung clients", started.elapsed());
    drop(hung);
}

#[test]
fn what_goes_in_comes_out_or_is_refused_at_the_door() {
    let rig = Rig::start();
    let c = rig.client();
    let a = c.issue("test-admin-token", None).unwrap();
    let send = |data: serde_json::Value| {
        let body = json!({"id": TaskId::random(), "address": a.address, "start": "now", "lifetime": 60, "expiry_address": a.address, "data": data, "receipt": Receipt::random()}).to_string();
        rig.raw(&format!("POST /v1/send HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()))
    };
    let nested = |n: usize| serde_json::from_str::<serde_json::Value>(&format!("{}{}", "[".repeat(n), "]".repeat(n))).unwrap();
    // As deep as allowed: sent, and then it can be claimed (the answer wraps it in more levels).
    assert!(send(nested(MAX_JSON_DEPTH)).starts_with("HTTP/1.1 200"));
    let claim = ClaimReq { address: a.address, secret: a.secret.clone(), lease: Lease::new(30).unwrap() };
    assert!(matches!(c.claim(&claim).unwrap(), ClaimResult::Claimed { .. }));
    // One level deeper, a number that would be rounded, a number that would swell: refused.
    assert!(send(nested(MAX_JSON_DEPTH + 1)).starts_with("HTTP/1.1 400"));
    assert!(send(serde_json::from_str("12345678901234567890123").unwrap()).starts_with("HTTP/1.1 400"));
    assert!(send(serde_json::from_str("[1e300]").unwrap()).starts_with("HTTP/1.1 400"));
}

#[test]
fn requests_that_could_be_read_two_ways_are_refused() {
    let rig = Rig::start();
    let chunked = "POST /v1/lookup HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\nGET /v1/health HTTP/1.1\r\n\r\n";
    let twice = "POST /v1/lookup HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nContent-Length: 40\r\n\r\n{}";
    for bad in [chunked, twice] {
        let answer = rig.raw(bad);
        assert!(answer.starts_with("HTTP/1.1 400"), "{answer}");
        assert_eq!(answer.matches("HTTP/1.1").count(), 1, "one answer per connection: {answer}");
    }
}

// ---- peek, ready, wait, existing --------------------------------------------------------------------------------

#[test]
fn wait_returns_when_something_arrives_or_falls_due_and_not_before_the_time_is_up() {
    let rig = Rig::start();
    let slow = Client::new(vec![rig.addr.clone()], Duration::from_secs(30));
    let c = rig.client();
    let (a, e) = (c.issue("test-admin-token", None).unwrap(), c.issue("test-admin-token", None).unwrap());
    let wait = |seconds: u32| WaitReq { address: a.address, secret: a.secret.clone(), seconds };
    // nothing will come: it answers when the time is up, not at once and not much later
    let t0 = std::time::Instant::now();
    assert_eq!(slow.wait(&wait(1)).unwrap(), ReadyResult::Ready { ready: 0, next_at: None, next_in: None });
    assert!(t0.elapsed() >= Duration::from_millis(900) && t0.elapsed() < Duration::from_secs(3), "{:?}", t0.elapsed());
    // something arrives while it waits: it answers within a moment, far inside the ten seconds
    let sender = Client::new(vec![rig.addr.clone()], Duration::from_secs(5));
    let (to, ex) = (a.address, e.address);
    let th = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        sender.send(&task(to, ex, 30)).unwrap();
    });
    let t0 = std::time::Instant::now();
    assert!(matches!(slow.wait(&wait(10)).unwrap(), ReadyResult::Ready { ready: 1, .. }));
    // a waiter that only asked again would answer at its one-second recheck: this is the service ringing its bell
    assert!(t0.elapsed() < Duration::from_millis(900), "an arrival woke it after {:?}", t0.elapsed());
    th.join().unwrap();
    // it is there now: no waiting at all
    let t0 = std::time::Instant::now();
    assert!(matches!(slow.wait(&wait(10)).unwrap(), ReadyResult::Ready { ready: 1, .. }));
    assert!(t0.elapsed() < Duration::from_secs(1));
    // a task that starts in two seconds: it answers when the task falls due
    let (b, _) = (c.issue("test-admin-token", None).unwrap(), ());
    let mut later = task(b.address, e.address, 30);
    later.start = Start::In(Delay::new(2).unwrap());
    c.send(&later).unwrap();
    let t0 = std::time::Instant::now();
    let w = WaitReq { address: b.address, secret: b.secret.clone(), seconds: 20 };
    assert!(matches!(slow.wait(&w).unwrap(), ReadyResult::Ready { ready: 1, .. }));
    assert!(t0.elapsed() >= Duration::from_millis(1500) && t0.elapsed() < Duration::from_secs(4), "{:?}", t0.elapsed());
    // a wrong secret is answered at once; a silly time is refused
    let bad = WaitReq { address: a.address, secret: Secret::random(), seconds: 20 };
    let t0 = std::time::Instant::now();
    assert_eq!(slow.wait(&bad).unwrap(), ReadyResult::BadSecret);
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert!(matches!(slow.wait(&wait(0)), Err(Error::Refused(m)) if m.starts_with("400")));
    assert!(matches!(slow.wait(&wait(31)), Err(Error::Refused(m)) if m.starts_with("400")));
}

#[test]
fn the_service_peeks_readies_and_answers_an_existing_send() {
    let rig = Rig::start();
    let c = rig.client();
    let (a, e) = (c.issue("test-admin-token", None).unwrap(), c.issue("test-admin-token", None).unwrap());
    let mut t = task(a.address, e.address, 30);
    t.existing = Some(Existing::Return);
    c.send(&t).unwrap();
    let mut other = t.clone();
    other.data = Payload::new(json!({"n": 2})).unwrap();
    assert!(matches!(c.send(&other).unwrap(), SendResult::Exists { state: TaskState::Waiting, yours: true, .. }));
    assert!(matches!(c.ready(&ReadyReq { address: a.address, secret: a.secret.clone() }).unwrap(), ReadyResult::Ready { ready: 1, .. }));
    match c.peek(&PeekReq { address: a.address, secret: a.secret.clone(), limit: 10 }).unwrap() {
        PeekResult::Tasks { tasks, total: 1 } => assert_eq!((tasks[0].id, tasks[0].attempt), (t.id, 0)),
        other => panic!("{other:?}"),
    }
    // the look left it unclaimed
    assert!(matches!(
        c.claim(&ClaimReq { address: a.address, secret: a.secret.clone(), lease: Lease::new(30).unwrap() }).unwrap(),
        ClaimResult::Claimed { .. }
    ));
    assert!(matches!(
        c.recall(&LookupReq { id: t.id, receipt: t.receipt.clone() }).unwrap(),
        RecallResult::Recalled { state: TaskState::Claimed, .. }
    ));
    // a send without `existing` is not told anything new
    let mut plain = other.clone();
    plain.existing = None;
    assert_eq!(c.send(&plain).unwrap(), SendResult::Refused { reason: SendRefusal::IdTaken });
}

/// Fault looked for: a new service on a database that lacks steps 5 to 7 answering "unavailable, the call may or may not
/// have happened" (a lie: nothing happened, and repeating will never help) and dropping and remaking its database
/// connection for every such call. It must say which step is missing, at once, keep its connections, and go on
/// sending, claiming and finishing.
#[test]
fn a_new_service_on_an_older_database_says_what_is_missing_and_still_does_the_old_work() {
    let old = format!("{}\n{}\n{}", raventree_store::SCHEMA, raventree_store::STEPS[0].1, raventree_store::STEPS[1].1);
    let rig = Rig::start_with(&old);
    let c = rig.client();
    let (a, e) = (c.issue("test-admin-token", None).unwrap(), c.issue("test-admin-token", None).unwrap());
    let t = task(a.address, e.address, 30);
    assert!(matches!(c.send(&t).unwrap(), SendResult::Accepted { .. }));
    let pids = |rig: &Rig| -> Vec<i32> {
        let mut pg = Pg::connect(&format!("{} dbname={}", rig.admin, rig.db), NoTls).unwrap();
        pg.query("select pid from pg_stat_activity where datname = $1 and pid <> pg_backend_pid() order by pid", &[&rig.db])
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect()
    };
    // let every pool connection be made, then note them
    for _ in 0..12 {
        let _ = c.lookup(&LookupReq { id: t.id, receipt: t.receipt.clone() });
    }
    let before = pids(&rig);
    let secret = a.secret.clone();
    for _ in 0..12 {
        let t0 = std::time::Instant::now();
        match c.peek(&PeekReq { address: a.address, secret: secret.clone(), limit: 5 }) {
            Err(Error::Refused(m)) => assert!(m.contains("schema step") && m.contains("install-or-upgrade"), "{m}"),
            other => panic!("peek on a database without step 5: {other:?}"),
        }
        assert!(matches!(c.ready(&ReadyReq { address: a.address, secret: secret.clone() }), Err(Error::Refused(_))));
        assert!(matches!(c.recall(&LookupReq { id: t.id, receipt: t.receipt.clone() }), Err(Error::Refused(_))));
        assert!(matches!(c.wait(&WaitReq { address: a.address, secret: secret.clone(), seconds: 5 }), Err(Error::Refused(_))));
        assert!(t0.elapsed() < Duration::from_secs(2), "{:?}", t0.elapsed());
    }
    assert_eq!(pids(&rig), before, "the service dropped and remade its database connections because of calls the database cannot answer");
    // the old work goes on
    let w = match c.claim(&ClaimReq { address: a.address, secret: a.secret.clone(), lease: Lease::new(30).unwrap() }).unwrap() {
        ClaimResult::Claimed { task } => task,
        r => panic!("{r:?}"),
    };
    let fin = FinishReq {
        address: a.address,
        secret: a.secret.clone(),
        id: w.id,
        attempt: w.attempt,
        result: Payload::empty(),
        follow_ups: FollowUps::default(),
    };
    assert_eq!(c.finish(&fin).unwrap(), FinishResult::Finished);
}

/// The service refuses to start on a database that would lose accepted tasks in a crash, and says why.
#[test]
fn the_service_will_not_start_on_a_database_that_does_not_wait_for_the_disk() {
    let rig = Rig::start();
    let mut admin = Pg::connect(&format!("{} dbname=postgres", rig.admin), NoTls).unwrap();
    admin.batch_execute(&format!("alter database {} set synchronous_commit = off", rig.db)).unwrap();
    let params = format!("{} dbname={}", rig.admin, rig.db);
    let out = Command::new(env!("CARGO_BIN_EXE_raventree-service")).args(["--listen", "127.0.0.1:0", "--db", &params]).output().unwrap();
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("synchronous_commit is off"), "{}", String::from_utf8_lossy(&out.stderr));
}

/// A task that did not come in through this service (another copy, a person with psql) is still seen by a waiter, within a
/// second or so: the store sends no nudge, so the waiter asks again.
#[test]
fn a_wait_sees_a_task_that_came_in_another_way_within_a_moment() {
    let rig = Rig::start();
    let slow = Client::new(vec![rig.addr.clone()], Duration::from_secs(30));
    let c = rig.client();
    let (a, e) = (c.issue("test-admin-token", None).unwrap(), c.issue("test-admin-token", None).unwrap());
    let params = format!("{} dbname={}", rig.admin, rig.db);
    let (to, ex) = (a.address, e.address);
    let th = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(600));
        let mut store = raventree_store::Store::connect(&params).unwrap();
        store.send(&task(to, ex, 30)).unwrap();
    });
    let t0 = std::time::Instant::now();
    let w = WaitReq { address: a.address, secret: a.secret.clone(), seconds: 20 };
    assert!(matches!(slow.wait(&w).unwrap(), ReadyResult::Ready { ready: 1, .. }));
    assert!(t0.elapsed() < Duration::from_millis(3500), "{:?}", t0.elapsed());
    th.join().unwrap();
}

/// What a stranger meets first: `--help` says what the program does, a wrong flag says so and shows the usage, a connection
/// string with no database name says what is missing (libpq would otherwise look for a database named after the user), and
/// `--issue` makes an address without any HTTP or admin token.
#[test]
fn the_command_line_explains_itself_and_can_issue_an_address() {
    let bin = env!("CARGO_BIN_EXE_raventree-service");
    let run = |args: &[&str]| Command::new(bin).args(args).output().unwrap();
    let help = run(&["--help"]);
    assert_eq!(help.status.code(), Some(0));
    let text = String::from_utf8_lossy(&help.stdout);
    assert!(text.contains("--install-or-upgrade") && text.contains("--issue") && text.contains("--listen"), "{text}");
    let wrong = run(&["--listn", "127.0.0.1:1"]);
    assert_eq!(wrong.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&wrong.stderr).contains("unknown flag --listn")
            && String::from_utf8_lossy(&wrong.stderr).contains("--install-or-upgrade")
    );
    let nameless = run(&["--listen", "127.0.0.1:1", "--db", "host=127.0.0.1 user=x"]);
    assert_eq!(nameless.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&nameless.stderr).contains("dbname="), "{}", String::from_utf8_lossy(&nameless.stderr));
    // --issue on a real database
    let rig = Rig::start();
    let params = format!("{} dbname={}", rig.admin, rig.db);
    let issued = run(&["--db", &params, "--issue"]);
    assert_eq!(issued.status.code(), Some(0), "{}", String::from_utf8_lossy(&issued.stderr));
    let got: Issued = serde_json::from_slice(&issued.stdout).unwrap();
    // and the address it made can be used
    let c = rig.client();
    let other = c.issue("test-admin-token", None).unwrap();
    let t = task(got.address, other.address, 30);
    assert!(matches!(c.send(&t).unwrap(), SendResult::Accepted { .. }));
    let again = run(&["--db", &params, "--issue", "--address", &got.address.to_string()]);
    assert_eq!(again.status.code(), Some(0));
    let new_secret: Issued = serde_json::from_slice(&again.stdout).unwrap();
    assert_eq!(new_secret.address, got.address);
    assert!(
        matches!(
            c.claim(&ClaimReq { address: got.address, secret: got.secret.clone(), lease: Lease::new(5).unwrap() }).unwrap(),
            ClaimResult::BadSecret
        ),
        "the old secret must stop working when the address is issued again"
    );
    assert!(matches!(
        c.claim(&ClaimReq { address: got.address, secret: new_secret.secret, lease: Lease::new(5).unwrap() }).unwrap(),
        ClaimResult::Claimed { .. }
    ));
}
