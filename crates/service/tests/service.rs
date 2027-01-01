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
        let admin = std::env::var("RAVENTREE_TEST_DB").expect("set RAVENTREE_TEST_DB (see crates/store/tests/store.rs)");
        let db = format!("rv_{}", TaskId::random().uuid().simple());
        Pg::connect(&format!("{admin} dbname=postgres"), NoTls).unwrap().batch_execute(&format!("create database {db}")).unwrap();
        let params = format!("{admin} dbname={db}");
        install(&params, &full_schema()).unwrap();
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
