//! The seventh promise of PROTOCOL.md: a person is told of a dead letter, and of expiry that has stopped. Each test uses a real
//! database (RAVENTREE_TEST_DB, as in the store's tests), and the last two are the promise shown failing when the thing it rests
//! on is broken.

use postgres::{Client as Pg, NoTls};
use raventree_store::{full_schema, install, Store};
use raventree_types::*;
use raventree_watch::*;
use serde_json::json;
use std::time::Duration;

struct Db {
    admin: String,
    name: String,
    params: String,
}
impl Db {
    fn new() -> Db {
        let admin = std::env::var("RAVENTREE_TEST_DB").expect("set RAVENTREE_TEST_DB (see crates/store/tests/store.rs)");
        let name = format!("rv_{}", TaskId::random().uuid().simple());
        Pg::connect(&format!("{admin} dbname=postgres"), NoTls).unwrap().batch_execute(&format!("create database {name}")).unwrap();
        let params = format!("{admin} dbname={name}");
        install(&params, &full_schema()).unwrap();
        Db { admin, name, params }
    }
    fn sql(&self) -> Pg {
        Pg::connect(&self.params, NoTls).unwrap()
    }
}
impl Drop for Db {
    fn drop(&mut self) {
        if let Ok(mut c) = Pg::connect(&format!("{} dbname=postgres", self.admin), NoTls) {
            let _ = c.batch_execute(&format!("drop database {} with (force)", self.name));
        }
    }
}

/// The store as a door. `expiring` says whether anything is expiring tasks, as the service's loop does: when it is off, the
/// service's expiry has stopped.
struct StoreDoor {
    store: Store,
    expiring: bool,
}
impl Door for StoreDoor {
    fn send(&mut self, t: &NewTask) -> Result<SendResult, String> {
        self.store.send(t).map_err(|e| e.to_string())
    }
    fn claim(&mut self, r: &ClaimReq) -> Result<ClaimResult, String> {
        if self.expiring {
            self.store.expire(100).map_err(|e| e.to_string())?;
        }
        self.store.claim(r).map_err(|e| e.to_string())
    }
    fn finish(&mut self, r: &FinishReq) -> Result<FinishResult, String> {
        self.store.finish(r).map_err(|e| e.to_string())
    }
    fn peek(&mut self, r: &PeekReq) -> Result<PeekResult, String> {
        self.store.peek(r).map_err(|e| e.to_string())
    }
}

#[derive(Default)]
struct Heard(Vec<String>);
impl Alarm for Heard {
    fn say(&mut self, m: &str) {
        self.0.push(m.to_string());
    }
}

fn setup(db: &Db, expiring: bool) -> (StoreDoor, Config, Secret) {
    let mut store = Store::connect(&db.params).unwrap();
    let (a, k) = (Address::random(), Secret::random());
    store.issue(a, &k).unwrap();
    let dead = Secret::random();
    store.issue(Address::DEAD_LETTER, &dead).unwrap();
    let mut cfg = Config::new((a, k), Some(dead.clone()));
    cfg.grace = Duration::from_millis(1500);
    cfg.repeat = Duration::from_secs(3600);
    (StoreDoor { store, expiring }, cfg, dead)
}

/// A dead letter: a notice that nobody read for an hour. Made as the store's tests make one.
fn make_dead_letter(db: &Db, door: &mut StoreDoor) {
    let (a, k) = (Address::random(), Secret::random());
    door.store.issue(a, &k).unwrap();
    let t = NewTask {
        id: TaskId::random(),
        address: a,
        start: Start::Now,
        lifetime: Lifetime::new(1).unwrap(),
        expiry_address: a,
        data: Payload::new(json!({"x": 1})).unwrap(),
        receipt: Receipt::random(),
        existing: None,
    };
    door.store.send(&t).unwrap();
    std::thread::sleep(Duration::from_millis(1300));
    door.store.expire(10).unwrap();
    // its notice is a live task at `a`; nobody reads it for two hours (a test may move its start back; the store never does): the store makes the dead letter
    db.sql().batch_execute("set session_replication_role = replica; update raventree.task set not_before = now() - interval '2 hours' where kind = 'notice'; set session_replication_role = origin;").unwrap();
    door.store.expire(10).unwrap();
}

#[test]
fn a_quiet_store_says_nothing_and_the_canary_comes_back() {
    let db = Db::new();
    let (mut door, cfg, _) = setup(&db, true);
    let mut st = State::default();
    let mut heard = Heard::default();
    for _ in 0..3 {
        let f = tick(&mut door, &cfg, &mut st);
        assert!(f.is_empty(), "{f:?}");
        st.report(&f, &cfg, &mut heard);
        std::thread::sleep(Duration::from_millis(1300)); // the canary lives a second
    }
    assert!(heard.0.is_empty(), "{:?}", heard.0);
}

#[test]
fn a_dead_letter_is_said_once_and_again_only_after_the_repeat_time() {
    let db = Db::new();
    let (mut door, mut cfg, _) = setup(&db, true);
    make_dead_letter(&db, &mut door);
    let mut st = State::default();
    let mut heard = Heard::default();
    let f = tick(&mut door, &cfg, &mut st);
    assert!(f.iter().any(|f| matches!(f, Finding::DeadLetters { count: 1, .. })), "{f:?}");
    assert_eq!(st.report(&f, &cfg, &mut heard), 1);
    assert!(heard.0[0].contains("dead letter"), "{:?}", heard.0);
    let f = tick(&mut door, &cfg, &mut st);
    assert_eq!(st.report(&f, &cfg, &mut heard), 0, "said again at once");
    cfg.repeat = Duration::ZERO;
    let f = tick(&mut door, &cfg, &mut st);
    assert_eq!(st.report(&f, &cfg, &mut heard), 1, "not said again after the repeat time");
}

/// The promise shown failing when what it rests on is broken: nothing is expiring tasks (the service's loop has stopped), and
/// the canary never comes back.
#[test]
fn when_nothing_is_expiring_tasks_the_canary_does_not_come_back_and_it_is_said() {
    let db = Db::new();
    let (mut door, cfg, _) = setup(&db, false);
    let mut st = State::default();
    let mut heard = Heard::default();
    assert!(tick(&mut door, &cfg, &mut st).is_empty()); // the canary is sent
    std::thread::sleep(Duration::from_millis(1700)); // longer than the grace
    let f = tick(&mut door, &cfg, &mut st);
    assert!(f.iter().any(|f| matches!(f, Finding::CanaryLate { .. })), "{f:?}");
    st.report(&f, &cfg, &mut heard);
    assert!(heard.0.iter().any(|m| m.contains("not working")), "{:?}", heard.0);
}

/// The same, for the other half: a wrong dead-letter secret is not "no dead letters".
#[test]
fn a_wrong_secret_for_the_dead_letter_address_is_said_and_not_taken_for_none() {
    let db = Db::new();
    let (mut door, mut cfg, _) = setup(&db, true);
    cfg.dead_secret = Some(Secret::random());
    let mut st = State::default();
    let f = tick(&mut door, &cfg, &mut st);
    assert!(f.contains(&Finding::DeadSecretWrong), "{f:?}");
}

/// What `--once` does: look, wait for the canary's notice, look again and send nothing new. A working store leaves nothing waiting.
#[test]
fn a_once_run_sees_its_own_canary_come_back_and_leaves_none_waiting() {
    let db = Db::new();
    let (mut door, cfg, _) = setup(&db, true);
    let mut st = State::default();
    assert!(tick(&mut door, &cfg, &mut st).is_empty());
    assert!(st.canary_waiting());
    std::thread::sleep(Duration::from_millis(1300));
    st.no_new_canary = true;
    assert!(tick(&mut door, &cfg, &mut st).is_empty());
    assert!(!st.canary_waiting(), "the canary's notice did not clear it");
}
