//! The first test. Sends thousands of empty tasks through several services while workers die,
//! stall and answer twice, and while the collector, a service and Postgres are killed with
//! SIGKILL. Passes only if the test's own books balance: sent = finished + expired, every expiry
//! has exactly one notice, nothing was handed out early, nothing ended twice.

use crate::ledger::{Claim, Ledger, Sent};
use crate::{conformance, die, mutants, Opts};
use postgres::{Client as Pg, NoTls};
use raventree_client::{Client, Error};
use raventree_store::{full_schema, install};
use raventree_types::*;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

fn now() -> i64 {
    Timestamp::local_now().micros()
}
fn sleep_ms(ms: u64) {
    thread::sleep(Duration::from_millis(ms));
}
fn sleep_until(micros: i64) {
    let d = micros - now();
    if d > 0 {
        thread::sleep(Duration::from_micros(d as u64));
    }
}

/// A repeatable pseudo-random number for a task and a purpose: the same task behaves the same way
/// every time it is seen, whichever process sees it.
fn mix(seed: u64, id: TaskId, salt: u64) -> u64 {
    let b = id.uuid().as_u128();
    let mut x = (b as u64) ^ ((b >> 64) as u64) ^ seed ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[derive(Clone, Copy, PartialEq)]
enum Class {
    Good,
    /// Dies on every claim: the task can only expire.
    Poison,
    /// Dies on the first claim and never answers it.
    DieOnce,
    /// Answers the first claim shortly after its lease has ended, while a second worker holds the task
    /// (the second holder is slow, so the stale answer arrives during a live lease with another attempt number).
    Stall,
    /// Sent to an address with only one careful, slow worker, so nobody else claims it when its lease
    /// ends; it answers the first claim late anyway. Only the lease's end can refuse that answer.
    Lone,
    /// Answers the first claim twice.
    Double,
    /// Renews its lease once, then answers after the first lease would have ended.
    Renewer,
}

fn class(seed: u64, id: TaskId) -> Class {
    match mix(seed, id, 1) % 1000 {
        0..=19 => Class::Poison,
        20..=69 => Class::DieOnce,
        70..=149 => Class::Stall,
        150..=199 => Class::Double,
        200..=249 => Class::Renewer,
        250..=279 => Class::Lone,
        _ => Class::Good,
    }
}

struct Ctx {
    client: Client,
    work: Address,
    work_secret: Secret,
    work2: Address,
    work2_secret: Secret,
    collector: Address,
    seed: u64,
    fast: bool,
    ledger: Mutex<Ledger>,
    stop: AtomicBool,
    spawned: Mutex<Vec<JoinHandle<()>>>,
}

impl Ctx {
    fn with<R>(&self, f: impl FnOnce(&mut Ledger) -> R) -> R {
        f(&mut self.ledger.lock().unwrap())
    }
    fn spawn(self: &Arc<Self>, f: impl FnOnce(&Ctx) + Send + 'static) {
        let me = self.clone();
        self.spawned.lock().unwrap().push(thread::spawn(move || f(&me)));
    }
}

// ---- senders -------------------------------------------------------------------------------------

fn sender(ctx: &Arc<Ctx>, indices: Vec<u64>, total: u64, t0: Instant, duration: f64) {
    for k in indices {
        let due = t0 + Duration::from_secs_f64(k as f64 * duration / total as f64);
        if let Some(wait) = due.checked_duration_since(Instant::now()) {
            thread::sleep(wait);
        }
        let id = TaskId::random();
        let poison = class(ctx.seed, id) == Class::Poison;
        let r = mix(ctx.seed, id, 4);
        // Later starts reach 20 s ahead and lifetimes 20-40 s; `--fast` shortens both for CI.
        let (later, base, spread) = if ctx.fast { (5, 8, 7) } else { (20, 20, 21) };
        let start = match r % 100 {
            _ if poison => Start::Now,
            0..=69 => Start::Now,
            70..=89 => Start::In(Delay::new(1 + (r >> 8) % later).unwrap()),
            _ => Start::At(Timestamp::from_micros(now() + (1 + (r >> 8) as i64 % later as i64) * 1_000_000).unwrap()),
        };
        let lifetime = if poison { 6 } else { base + (r >> 16) % spread } as u32;
        let t = NewTask {
            id,
            address: home(ctx, id).0,
            start,
            lifetime: Lifetime::new(lifetime).unwrap(),
            expiry_address: ctx.collector,
            data: Payload::empty(),
            receipt: Receipt::random(),
            // one send in three asks for what exists, and a repeat after a lost answer flips that: it must still be the same send
            existing: (mix(ctx.seed, id, 6) % 3 == 0).then_some(Existing::Return),
        };
        send_one(ctx, &t);
    }
}

fn send_one(ctx: &Ctx, first_try: &NewTask) {
    let first = now();
    // a repeat is the same task, asking for what exists the other way round from the first send
    let mut again = first_try.clone();
    again.existing = if first_try.existing.is_some() { None } else { Some(Existing::Return) };
    let mut t = first_try;
    let patience = Duration::from_secs(120);
    if mix(ctx.seed, t.id, 3) % 100 < 12 {
        // The answer is lost: send once and look away. The sender knows only that it does not know.
        let _ = ctx.client.send(t);
        ctx.with(|l| l.count("answers_lost"));
        if mix(ctx.seed, t.id, 5).is_multiple_of(2) {
            // Ask the store what became of it, by the receipt only the sender holds.
            let req = LookupReq { id: t.id, receipt: t.receipt.clone() };
            let found = loop {
                match ctx.client.lookup(&req) {
                    Err(Error::Unreachable(_)) if first + 120_000_000 > now() => sleep_ms(100),
                    other => break other,
                }
            };
            match found {
                Ok(LookupResult::NotFound) => ctx.with(|l| l.count("lookup_said_not_found_then_resent")),
                Ok(_) => {
                    ctx.with(|l| {
                        l.count("resolved_by_lookup");
                        l.sent(t.id, Sent { not_before: first, expires_at: None });
                    });
                    return;
                }
                Err(e) => return ctx.with(|l| l.violation(format!("{}: lookup failed: {e}", t.id))),
            }
        } else {
            ctx.with(|l| l.count("resent_after_lost_answer"));
            t = &again;
        }
    }
    let answer = ctx.client.send_until_answered(t, patience);
    let done = now();
    match answer {
        Ok(SendResult::Accepted { not_before, expires_at }) | Ok(SendResult::AlreadyAccepted { not_before, expires_at }) => {
            let (lo, hi) = match t.start {
                Start::Now => (first, done),
                Start::In(d) => (first + d.get() as i64 * 1_000_000, done + d.get() as i64 * 1_000_000),
                Start::At(ts) => (ts.micros(), ts.micros()),
            };
            ctx.with(|l| {
                if not_before.micros() < lo - 2000 || not_before.micros() > hi + 2000 {
                    l.violation(format!(
                        "{}: the store started it at {} but the sender can say only {lo}..{hi}",
                        t.id,
                        not_before.micros()
                    ));
                }
                if expires_at.micros() - not_before.micros() != t.lifetime.get() as i64 * 1_000_000 {
                    l.violation(format!(
                        "{}: lifetime {} s became {} us",
                        t.id,
                        t.lifetime.get(),
                        expires_at.micros() - not_before.micros()
                    ));
                }
                l.sent(t.id, Sent { not_before: not_before.micros(), expires_at: Some(expires_at.micros()) });
            });
        }
        Ok(SendResult::Refused { reason: SendRefusal::AlreadyExpired }) => ctx.with(|l| l.count("send_refused_already_expired")),
        Ok(SendResult::Refused { reason }) => ctx.with(|l| l.violation(format!("{}: a send was refused: {reason:?}", t.id))),
        Ok(SendResult::Exists { .. }) => {
            ctx.with(|l| l.violation(format!("{}: the same task sent again was told it exists instead of `already_accepted`", t.id)))
        }
        Err(e) => ctx.with(|l| l.violation(format!("{}: a send never got a definite answer: {e}", t.id))),
    }
}

// ---- workers -------------------------------------------------------------------------------------

/// Where a task is collected, and with what secret.
fn home(c: &Ctx, id: TaskId) -> (Address, Secret) {
    if class(c.seed, id) == Class::Lone {
        (c.work2, c.work2_secret.clone())
    } else {
        (c.work, c.work_secret.clone())
    }
}

/// `lone` workers serve the second address: one at a time, no hurry.
fn worker(ctx: &Arc<Ctx>, lone: bool) {
    while !ctx.stop.load(Ordering::Relaxed) {
        let asked = now();
        let (address, secret) = if lone { (ctx.work2, ctx.work2_secret.clone()) } else { (ctx.work, ctx.work_secret.clone()) };
        let req = ClaimReq { address, secret, lease: Lease::new(2).unwrap() };
        match ctx.client.claim(&req) {
            Ok(ClaimResult::Claimed { task }) => {
                let got = now();
                let (id, attempt) = (task.id, task.attempt.get());
                ctx.with(|l| {
                    l.claimed(
                        id,
                        Claim {
                            attempt,
                            asked,
                            got,
                            not_before: task.not_before.micros(),
                            lease_end: task.leased_until.micros(),
                            uncertain: false,
                        },
                    )
                });
                if lone {
                    handle_lone(ctx, task);
                } else {
                    handle(ctx, task);
                }
            }
            Ok(ClaimResult::Empty) => sleep_ms(15),
            Ok(ClaimResult::BadSecret) => {
                ctx.with(|l| l.violation("the work address's own secret was refused".into()));
                sleep_ms(500)
            }
            Err(_) => sleep_ms(100),
        }
    }
}

fn handle(ctx: &Arc<Ctx>, t: WorkerTask) {
    let first = t.attempt.get() == 1;
    match class(ctx.seed, t.id) {
        Class::Poison => ctx.with(|l| l.count("worker_died_on_poison")),
        Class::DieOnce if first => ctx.with(|l| l.count("worker_died_once")),
        Class::Stall if first => ctx.spawn(move |c| {
            sleep_until(t.leased_until.micros() + 400_000);
            ctx_count(c, "worker_stalled");
            if let Some(r) = finish_loop(c, &t, false) {
                ctx_count(c, if matches!(r, FinishResult::Late) { "stalled_answer_refused" } else { "stalled_answer_NOT_refused" });
            }
        }),
        // The second holder of a stalled task is slow: its lease is live when the stale answer arrives.
        Class::Stall if t.attempt.get() == 2 => ctx.spawn(move |c| {
            sleep_ms(1200);
            finish_loop(c, &t, true);
        }),
        Class::Double if first => ctx.spawn(move |c| {
            ctx_count(c, "worker_answered_twice");
            finish_loop(c, &t, true);
            let again = finish_loop(c, &t, false);
            if let Some(FinishResult::Finished) = again {
                c.with(|l| l.violation(format!("{}: the second answer was `finished` again", t.id)));
            }
        }),
        Class::Renewer if first => ctx.spawn(move |c| {
            sleep_ms(1000);
            let asked = now();
            let req =
                RenewReq { address: c.work, secret: c.work_secret.clone(), id: t.id, attempt: t.attempt, lease: Lease::new(2).unwrap() };
            match c.client.renew(&req) {
                Ok(RenewResult::Renewed { leased_until }) => c.with(|l| {
                    l.renewed(t.id, t.attempt.get(), leased_until.micros());
                    l.answered(t.id, t.attempt.get(), "renew", asked, true);
                    l.count("renewed");
                }),
                Ok(_) => c.with(|l| l.answered(t.id, t.attempt.get(), "renew", asked, false)),
                Err(_) => c.with(|l| l.lease_uncertain(t.id, t.attempt.get())),
            }
            sleep_ms(1500);
            finish_loop(c, &t, true);
        }),
        _ => {
            sleep_ms(mix(ctx.seed, t.id, 6) % 30);
            finish_loop(ctx, &t, true);
        }
    }
}

fn handle_lone(ctx: &Arc<Ctx>, t: WorkerTask) {
    if t.attempt.get() == 1 {
        sleep_until(t.leased_until.micros() + 300_000);
        ctx_count(ctx, "lone_worker_stalled");
        if let Some(r) = finish_loop(ctx, &t, false) {
            ctx_count(ctx, if matches!(r, FinishResult::Late) { "lone_answer_refused" } else { "lone_answer_NOT_refused" });
        }
    } else {
        finish_loop(ctx, &t, true);
    }
}

fn ctx_count(c: &Ctx, what: &'static str) {
    c.with(|l| l.count(what));
}

/// Answer a task until the store gives a definite answer. `retry` says whether to keep trying after
/// a lost answer (a good worker does; a stalled one has no reason to).
fn finish_loop(c: &Ctx, t: &WorkerTask, retry: bool) -> Option<FinishResult> {
    let follow = follow_up(c, t);
    let (address, secret) = home(c, t.id);
    let req = FinishReq {
        address,
        secret,
        id: t.id,
        attempt: t.attempt,
        result: Payload::new(json!({"done": true})).unwrap(),
        follow_ups: FollowUps::new(follow.iter().cloned().collect()).unwrap(),
    };
    let first = now();
    loop {
        match c.client.finish(&req) {
            Ok(r) => {
                let got = now();
                let accepted = matches!(r, FinishResult::Finished | FinishResult::AlreadyFinished);
                c.with(|l| {
                    l.answered(t.id, t.attempt.get(), "finish", first, accepted);
                    match &r {
                        FinishResult::Finished | FinishResult::AlreadyFinished => {
                            l.finished(t.id, t.attempt.get(), r == FinishResult::Finished, got);
                            if let Some(f) = &follow {
                                if l.sent(f.id, Sent { not_before: first, expires_at: None }) {
                                    l.count("follow_ups_sent_by_finish");
                                }
                            }
                        }
                        FinishResult::Late => l.count("finish_refused_late"),
                        other => l.violation(format!("{}: a finish was answered {other:?}", t.id)),
                    }
                });
                return Some(r);
            }
            Err(Error::Unreachable(_)) if retry && now() < first + 90_000_000 => sleep_ms(100),
            Err(Error::Unreachable(_)) => {
                c.with(|l| l.count("finish_answer_lost_not_retried"));
                return None;
            }
            Err(e) => {
                c.with(|l| l.violation(format!("{}: a finish was refused outright: {e}", t.id)));
                return None;
            }
        }
    }
}

/// Some tasks send one follow-up when they finish. Its id and receipt come from the parent's id,
/// so a repeated finish carries the very same follow-up.
fn follow_up(c: &Ctx, t: &WorkerTask) -> Option<NewTask> {
    let is_follow_up = t.data.json().get("depth").is_some();
    if is_follow_up || class(c.seed, t.id) == Class::Poison || mix(c.seed, t.id, 2) % 100 >= 8 {
        return None;
    }
    let derived = |salt: u64| mix(c.seed, t.id, salt);
    let id = TaskId::from_uuid(uuid_from(derived(10), derived(11)));
    let receipt = Receipt::from_hex(&format!("{:016x}{:016x}{:016x}{:016x}", derived(12), derived(13), derived(14), derived(15))).unwrap();
    Some(NewTask {
        id,
        address: c.work,
        start: Start::Now,
        lifetime: Lifetime::new(if c.fast { 12 } else { 30 }).unwrap(),
        expiry_address: c.collector,
        data: Payload::new(json!({"depth": 1})).unwrap(),
        receipt,
        existing: None,
    })
}

fn uuid_from(a: u64, b: u64) -> uuid::Uuid {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&a.to_le_bytes());
    bytes[8..].copy_from_slice(&b.to_le_bytes());
    uuid::Builder::from_random_bytes(bytes).into_uuid()
}

// ---- processes -----------------------------------------------------------------------------------

struct Rig {
    exe_dir: PathBuf,
    out: PathBuf,
    db_params: String,
    ports: Vec<u16>,
    token_file: PathBuf,
    services: Vec<Mutex<Option<Child>>>,
    collector: Mutex<Option<Child>>,
    collector_args: Mutex<Vec<String>>,
    collector_secret: Mutex<String>,
}

impl Rig {
    fn start_service(&self, i: usize) {
        let log = std::fs::OpenOptions::new().create(true).append(true).open(self.out.join(format!("service-{i}.log"))).unwrap();
        let child = Command::new(self.exe_dir.join("raventree-service"))
            .args(["--listen", &format!("127.0.0.1:{}", self.ports[i]), "--db", &self.db_params])
            .args(["--admin-token-file", self.token_file.to_str().unwrap(), "--threads", "8"])
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap_or_else(|e| die(&format!("cannot start the service: {e}")));
        *self.services[i].lock().unwrap() = Some(child);
    }
    fn kill_service(&self, i: usize) {
        if let Some(mut c) = self.services[i].lock().unwrap().take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
    fn start_collector(&self) {
        let log = std::fs::OpenOptions::new().create(true).append(true).open(self.out.join("collector.log")).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .arg("collector")
            .args(self.collector_args.lock().unwrap().iter())
            .env("RV_SECRET", &*self.collector_secret.lock().unwrap())
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap();
        *self.collector.lock().unwrap() = Some(child);
    }
    fn kill_collector(&self) {
        if let Some(mut c) = self.collector.lock().unwrap().take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
    fn urls(&self) -> Vec<String> {
        self.ports.iter().map(|p| format!("127.0.0.1:{p}")).collect()
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn shell(cmd: &str) {
    let ok = Command::new("sh").args(["-c", cmd]).stdout(Stdio::null()).status().map(|s| s.success()).unwrap_or(false);
    if !ok {
        eprintln!("raventree-soak: command failed: {cmd}");
    }
}

enum Event {
    Collector,
    Service(usize),
    Postgres,
}

// ---- the run -------------------------------------------------------------------------------------

pub struct Outcome {
    pub violations: Vec<String>,
    pub summary: serde_json::Value,
}

/// One soak run against a fresh database. `names` and `strip` break the store on purpose.
pub fn soak(o: &Opts, names: &[&str], strip: bool, out: &Path) -> Outcome {
    let tasks: u64 = o.num("tasks", 10_000);
    let duration: f64 = o.num("duration", 60.0);
    let n_services: usize = o.num("services", 3);
    let n_workers: usize = o.num("workers", 12);
    let n_senders: usize = o.num("senders", 4);
    let seed: u64 = o.num("seed", u64::from_le_bytes(random_bytes()));
    let pg = o.req("pg").to_string();
    let (pg_kill, pg_start) = (o.str("pg-kill").map(String::from), o.str("pg-start").map(String::from));
    std::fs::create_dir_all(out).unwrap();
    let exe_dir = std::env::current_exe().unwrap().parent().unwrap().to_path_buf();

    // A fresh database with the (possibly broken) schema.
    let dbname = format!("rv_soak_{}", TaskId::random().uuid().simple());
    Pg::connect(&format!("{pg} dbname=postgres"), NoTls).unwrap().batch_execute(&format!("create database {dbname}")).unwrap();
    let db_params = format!("{pg} dbname={dbname}");
    let schema = mutants::apply(&full_schema(), names, strip).unwrap_or_else(|e| die(&e));
    install(&db_params, &schema).unwrap_or_else(|e| die(&e.to_string()));
    // The raw-JSON checks get a database of their own, so what they leave behind is not counted.
    let mut early = vec![];
    if names.is_empty() || names == ["lifetime-unchecked"] {
        let side = format!("{dbname}_c");
        Pg::connect(&format!("{pg} dbname=postgres"), NoTls).unwrap().batch_execute(&format!("create database {side}")).unwrap();
        install(&format!("{pg} dbname={side}"), &schema).unwrap_or_else(|e| die(&e.to_string()));
        early = conformance::check(&mut Pg::connect(&format!("{pg} dbname={side}"), NoTls).unwrap());
        Pg::connect(&format!("{pg} dbname=postgres"), NoTls).unwrap().batch_execute(&format!("drop database {side} with (force)")).unwrap();
    }

    let token = Secret::random().to_hex();
    let token_file = out.join("admin-token");
    std::fs::write(&token_file, &token).unwrap();
    let rig = Arc::new(Rig {
        exe_dir,
        out: out.to_path_buf(),
        db_params: db_params.clone(),
        ports: (0..n_services).map(|_| free_port()).collect(),
        token_file,
        services: (0..n_services).map(|_| Mutex::new(None)).collect(),
        collector: Mutex::new(None),
        collector_args: Mutex::new(vec![]),
        collector_secret: Mutex::new(String::new()),
    });
    for i in 0..n_services {
        rig.start_service(i);
    }
    let client = Client::new(rig.urls(), Duration::from_secs(5));
    let issue = |addr: Option<Address>| {
        let start = Instant::now();
        loop {
            match client.issue(&token, addr) {
                Ok(i) => return i,
                Err(_) if start.elapsed() < Duration::from_secs(20) => sleep_ms(100),
                Err(e) => die(&format!("cannot issue an address: {e}")),
            }
        }
    };
    let (work, work2, collector) = (issue(None), issue(None), issue(None));
    issue(Some(Address::DEAD_LETTER));

    let ledger_file = out.join("collector-ledger.txt");
    let _ = std::fs::remove_file(&ledger_file);
    *rig.collector_args.lock().unwrap() = vec![
        "--services".into(),
        rig.urls().join(","),
        "--address".into(),
        collector.address.to_string(),
        "--ledger".into(),
        ledger_file.to_str().unwrap().into(),
    ];
    *rig.collector_secret.lock().unwrap() = collector.secret.to_hex();
    rig.start_collector();

    let ctx = Arc::new(Ctx {
        client: Client::new(rig.urls(), Duration::from_secs(5)),
        work: work.address,
        work_secret: work.secret.clone(),
        work2: work2.address,
        work2_secret: work2.secret.clone(),
        collector: collector.address,
        seed,
        fast: o.flag("fast"),
        ledger: Mutex::new(Ledger::default()),
        stop: AtomicBool::new(false),
        spawned: Mutex::new(vec![]),
    });
    let t0 = Instant::now();
    let workers: Vec<_> = (0..n_workers + 2)
        .map(|i| {
            let c = ctx.clone();
            thread::spawn(move || worker(&c, i >= n_workers))
        })
        .collect();
    let senders: Vec<_> = (0..n_senders as u64)
        .map(|j| {
            let c = ctx.clone();
            let mine: Vec<u64> = (0..tasks).filter(|k| k % n_senders as u64 == j).collect();
            thread::spawn(move || sender(&c, mine, tasks, t0, duration))
        })
        .collect();

    // What gets killed, and when, spread over the sending time.
    let mut events: Vec<(f64, Event)> = vec![];
    let spread = |n: usize, offset: f64| (0..n).map(move |k| duration * ((k as f64 + 1.0) / (n as f64 + 1.0) + offset));
    for (k, at) in spread(o.num("collector-kills", 3), 0.0).enumerate() {
        let _ = k;
        events.push((at, Event::Collector));
    }
    for (k, at) in spread(o.num("service-kills", 2), 0.07).enumerate() {
        events.push((at, Event::Service(k % n_services)));
    }
    if pg_kill.is_some() {
        for at in spread(o.num("pg-kills", 2), -0.08) {
            events.push((at, Event::Postgres));
        }
    }
    events.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    let chaos = {
        let rig = rig.clone();
        let (pg_kill, pg_start) = (pg_kill.clone(), pg_start.clone());
        thread::spawn(move || {
            let mut kills = (0, 0, 0);
            for (at, ev) in events {
                if let Some(wait) = (t0 + Duration::from_secs_f64(at)).checked_duration_since(Instant::now()) {
                    thread::sleep(wait);
                }
                match ev {
                    Event::Collector => {
                        rig.kill_collector();
                        sleep_ms(1500);
                        rig.start_collector();
                        kills.0 += 1;
                    }
                    Event::Service(i) => {
                        rig.kill_service(i);
                        sleep_ms(1000);
                        rig.start_service(i);
                        kills.1 += 1;
                    }
                    Event::Postgres => {
                        shell(pg_kill.as_deref().unwrap());
                        sleep_ms(2500);
                        shell(pg_start.as_deref().unwrap());
                        kills.2 += 1;
                    }
                }
            }
            kills
        })
    };
    for s in senders {
        s.join().unwrap();
    }
    let send_time = t0.elapsed().as_secs_f64();
    let kills = chaos.join().unwrap();

    // Wait until the store has nothing left: every task has ended and every notice has been collected.
    let mut stuck = None;
    let patience = Instant::now() + Duration::from_secs(o.num("settle", 150));
    loop {
        let left = Pg::connect(&db_params, NoTls)
            .and_then(|mut c| c.query_one("select count(*) from raventree.task", &[]).map(|r| r.get::<_, i64>(0)));
        match left {
            Ok(0) => break,
            Ok(n) if Instant::now() > patience => {
                stuck = Some(n);
                break;
            }
            _ => sleep_ms(500),
        }
    }
    sleep_ms(500);
    ctx.stop.store(true, Ordering::Relaxed);
    for w in workers {
        w.join().unwrap();
    }
    let spawned: Vec<_> = ctx.spawned.lock().unwrap().drain(..).collect();
    for h in spawned {
        h.join().unwrap();
    }
    rig.kill_collector();

    // Read the collector's own book of notices.
    let mut notices: HashMap<TaskId, Vec<(TaskId, i64)>> = HashMap::new();
    for line in std::fs::read_to_string(&ledger_file).unwrap_or_default().lines() {
        let f: Vec<&str> = line.split(' ').collect();
        if let ["N", expired, notice, at] = f.as_slice() {
            if let (Ok(e), Ok(n), Ok(at)) = (expired.parse(), notice.parse(), at.parse::<i64>()) {
                notices.entry(TaskId::from_uuid(e)).or_default().push((TaskId::from_uuid(n), at));
            }
        }
    }
    let ledger = ctx.ledger.lock().unwrap();
    let mut violations = early;
    violations.extend(ledger.verify(&notices));
    if let Some(n) = stuck {
        violations.push(format!("{n} tasks were still in the store after {} s", o.num("settle", 150u64)));
    }

    // Only now ask the store, and only to compare.
    let mut finished_ids = HashSet::new();
    let mut expired_ids = HashMap::new();
    match Pg::connect(&db_params, NoTls)
        .and_then(|mut c| c.query("select id, outcome, notice_id from raventree.history where kind = 'task'", &[]))
    {
        Ok(rows) => {
            for r in rows {
                let id = TaskId::from_uuid(r.get(0));
                if r.get::<_, String>(1) == "finished" {
                    finished_ids.insert(id);
                } else {
                    expired_ids.insert(id, TaskId::from_uuid(r.get(2)));
                }
            }
        }
        Err(e) => violations.push(format!("could not read the store's history: {e}")),
    }
    let ledger_finished: HashSet<TaskId> = ledger.finishes.keys().copied().collect();
    let ledger_expired: HashSet<TaskId> = notices.keys().copied().collect();
    let mut compare = |what: &str, a: &HashSet<TaskId>, b: &HashSet<TaskId>| {
        if a != b {
            violations.push(format!(
                "the store and the test disagree on {what}: {} only in the test, {} only in the store",
                a.difference(b).count(),
                b.difference(a).count()
            ));
        }
    };
    compare("which tasks finished", &ledger_finished, &finished_ids);
    compare("which tasks expired", &ledger_expired, &expired_ids.keys().copied().collect());
    for (id, notice) in &expired_ids {
        if let Some(seen) = notices.get(id) {
            if seen.iter().any(|(n, _)| n != notice) {
                violations.push(format!("{id}: the collector saw a different notice from the one the store recorded"));
            }
        }
    }
    // Transactions the database itself refused (its constraints and triggers), as the services logged them.
    let db_refusals: usize = (0..n_services)
        .map(|i| {
            std::fs::read_to_string(out.join(format!("service-{i}.log"))).unwrap_or_default().matches("refused by the database").count()
        })
        .sum();
    let summary = json!({
        "db_refusals_logged": db_refusals,
        "seed": seed, "mutants": names, "constraints_stripped": strip,
        "tasks_sent_by_senders": tasks, "follow_ups_sent_by_finish": ledger.counts.get("follow_ups_sent_by_finish").copied().unwrap_or(0),
        "sent_total_in_ledger": ledger.sent.len(), "finished": ledger_finished.len(), "expired": ledger_expired.len(),
        "store_finished": finished_ids.len(), "store_expired": expired_ids.len(),
        "send_seconds": send_time, "total_seconds": t0.elapsed().as_secs_f64(),
        "kills": {"collector": kills.0, "service": kills.1, "postgres": kills.2},
        "counts": ledger.counts, "violations": violations.len(),
    });
    drop(ledger);
    rig.kill_collector();
    for i in 0..n_services {
        rig.kill_service(i);
    }
    if !o.flag("keep") {
        if let Ok(mut c) = Pg::connect(&format!("{pg} dbname=postgres"), NoTls) {
            let _ = c.batch_execute(&format!("drop database {dbname} with (force)"));
        }
    }
    Outcome { violations, summary }
}

fn report(out: &Path, outcome: &Outcome) {
    std::fs::write(out.join("summary.json"), serde_json::to_string_pretty(&outcome.summary).unwrap()).unwrap();
    std::fs::write(out.join("violations.txt"), outcome.violations.join("\n")).unwrap();
}

pub fn run(o: &Opts) -> i32 {
    let out = PathBuf::from(o.str("out").unwrap_or("/tmp/raventree-soak"));
    let names = o.list("mutate");
    let names: Vec<&str> = names.iter().map(|s| s.as_str()).collect();
    let outcome = soak(o, &names, o.flag("strip-constraints"), &out);
    report(&out, &outcome);
    println!("{}", serde_json::to_string_pretty(&outcome.summary).unwrap());
    for v in outcome.violations.iter().take(15) {
        println!("VIOLATION {v}");
    }
    if outcome.violations.is_empty() {
        println!("PASS");
        0
    } else {
        println!("FAIL: {} violations", outcome.violations.len());
        1
    }
}

/// Every mutant, with and without the database's own constraints, each in its own run. The test
/// must fail on all of them; this exits non-zero if any one passes.
pub fn mutants(o: &Opts) -> i32 {
    let out = PathBuf::from(o.str("out").unwrap_or("/tmp/raventree-mutants"));
    let only = o.list("only");
    let mut rows = vec![];
    let mut survivors = 0;
    for m in mutants::MUTANTS.iter().filter(|m| only.is_empty() || only.iter().any(|n| n == m.name)) {
        for strip in [false, true] {
            let dir = out.join(format!("{}{}", m.name, if strip { "-bare" } else { "" }));
            let outcome = soak(o, &[m.name], strip, &dir);
            report(&dir, &outcome);
            let refusals = outcome.summary["db_refusals_logged"].as_u64().unwrap_or(0);
            let by_test = !outcome.violations.is_empty();
            // Not seen by the test, but every wrong transaction was refused by the database's own checks.
            let by_db = !by_test && refusals > 0;
            survivors += (!by_test && !by_db) as i32;
            println!(
                "{} {:>26} constraints {:<7} {} ({} violations, {refusals} refusals by the database) first: {}",
                if by_test {
                    "CAUGHT BY TEST    "
                } else if by_db {
                    "CAUGHT BY DATABASE"
                } else {
                    "SURVIVED          "
                },
                m.name,
                if strip { "removed" } else { "kept" },
                m.what,
                outcome.violations.len(),
                outcome.violations.first().map(|s| s.as_str()).unwrap_or("-")
            );
            rows.push(json!({"mutant": m.name, "what": m.what, "constraints": if strip {"removed"} else {"kept"}, "caught_by_test": by_test, "caught_by_database": by_db, "db_refusals": refusals, "violations": outcome.violations.len(), "first": outcome.violations.first()}));
        }
    }
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(out.join("mutants.json"), serde_json::to_string_pretty(&rows).unwrap()).unwrap();
    if survivors > 0 {
        1
    } else {
        0
    }
}
