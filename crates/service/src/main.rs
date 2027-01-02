//! The Raventree service. It alone touches the database. It keeps no state of its own, so any
//! number of copies can run against one database, and every copy also expires due tasks.
//!
//!     raventree-service --listen 127.0.0.1:8480 --db "host=... user=... dbname=..." \
//!                       [--admin-token-file PATH] [--threads 16]
//!
//! `raventree-service --db "..." --install-or-upgrade` makes the schema in an empty database, or applies the steps an
//! older one lacks, prints what it did, and exits; it starts no server and is safe to run twice.
//!
//! The admin token (a file, so it is not on the command line) is for `POST /v1/admin/issue` only.
//! The service speaks plain HTTP, one request per connection: put it on a private network or behind
//! a TLS proxy.
//!
//! Two kinds of thread, so a slow client cannot take a database connection with it: one thread per
//! connection reads and checks the whole request against a deadline, and only then hands the typed
//! request to a small pool of threads that own database connections.

use raventree_store::{Error as StoreError, Store};
use raventree_types::*;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const MAX_BODY: usize = 2 * 1024 * 1024;
const MAX_HEAD: usize = 16 * 1024;
const MAX_CONNECTIONS: usize = 512;
/// A client has this long to send its whole request.
const READ_DEADLINE: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

struct Config {
    listen: String,
    db: String,
    admin_token: Option<Vec<u8>>,
    threads: usize,
}

fn die(msg: &str) -> ! {
    eprintln!("raventree-service: {msg}");
    std::process::exit(2)
}

const USAGE: &str = "raventree-service: the one process that touches the database.

  raventree-service --listen 127.0.0.1:8480 --db \"host=... user=... dbname=...\" [--admin-token-file PATH] [--threads 16]
      run the service (plain HTTP: keep it on a private network or behind a TLS proxy)
  raventree-service --db \"...\" --install-or-upgrade
      make the schema in an empty database, or apply the steps an older one lacks; prints what it did and exits (safe to run twice)
  raventree-service --db \"...\" --issue [--address UUID]
      make an address (or give UUID a new secret) and print {\"address\": ..., \"secret\": ...} as JSON; the secret is shown once
  raventree-service --help

--db is a libpq-style string and must name a database (dbname=...): create an empty one first (createdb, or `create database raventree`).
";

fn config() -> Config {
    let mut args = std::env::args().skip(1).peekable();
    if std::env::args().skip(1).any(|a| a == "--help" || a == "-h") {
        print!("{USAGE}");
        std::process::exit(0);
    }
    let db_flag = || {
        let db = std::env::args().skip_while(|a| a != "--db").nth(1).unwrap_or_else(|| die("--db is required (see --help)"));
        if !db.contains("dbname") {
            die("--db must name a database with dbname=... (without it libpq looks for one named after the user); make an empty one first");
        }
        db
    };
    if std::env::args().skip(1).any(|a| a == "--install-or-upgrade") {
        match raventree_store::install_or_upgrade(&db_flag()) {
            Ok(done) => println!("raventree-service: schema steps applied: {done:?}"),
            Err(e) => die(&e.to_string()),
        }
        std::process::exit(0);
    }
    if std::env::args().skip(1).any(|a| a == "--issue") {
        let mut args = std::env::args().skip_while(|a| a != "--address");
        let given = args.next().map(|_| args.next().unwrap_or_else(|| die("--address needs a UUID")));
        let address = given.map(|a| {
            serde_json::from_str::<Address>(&format!("\"{a}\""))
                .unwrap_or_else(|_| die("--address is a UUID, for example 2b0c6e1e-36f2-4c0c-9c63-5a2a1f1b7a10"))
        });
        let (address, secret) = (address.unwrap_or_else(Address::random), Secret::random());
        let mut store = Store::connect(&db_flag()).unwrap_or_else(|e| die(&e.to_string()));
        store.issue(address, &secret).unwrap_or_else(|e| die(&e.to_string()));
        println!("{}", json(&Issued { address, secret }));
        std::process::exit(0);
    }
    let (mut listen, mut db, mut token_file, mut threads) = (None, None, None, 16);
    while let Some(flag) = args.next() {
        if !["--listen", "--db", "--admin-token-file", "--threads"].contains(&flag.as_str()) {
            die(&format!("unknown flag {flag}\n\n{USAGE}"));
        }
        let value = args.next().unwrap_or_else(|| die(&format!("{flag} needs a value")));
        match flag.as_str() {
            "--listen" => listen = Some(value),
            "--db" if !value.contains("dbname") => die(
                "--db must name a database with dbname=... (without it libpq looks for one named after the user); make an empty one first",
            ),
            "--db" => db = Some(value),
            "--admin-token-file" => token_file = Some(value),
            "--threads" => threads = value.parse().unwrap_or_else(|_| die("--threads is a number")),
            _ => die(&format!("unknown flag {flag}\n\n{USAGE}")),
        }
    }
    let admin_token = token_file.map(|f| {
        let t = std::fs::read_to_string(&f).unwrap_or_else(|e| die(&format!("cannot read {f}: {e}")));
        t.trim().as_bytes().to_vec()
    });
    Config {
        listen: listen.unwrap_or_else(|| die("--listen is required (see --help)")),
        db: db.unwrap_or_else(|| die("--db is required (see --help)")),
        admin_token,
        threads,
    }
}

/// A request that has been read in full and passed the types.
enum Job {
    Health,
    Send(NewTask),
    Claim(ClaimReq),
    Renew(RenewReq),
    Finish(FinishReq),
    Lookup(LookupReq),
    Peek(PeekReq),
    Recall(LookupReq),
    Ready(ReadyReq),
    Issue(IssueReq),
}

/// Who has been told something arrived: a count per address, and a bell. A waiter that sees its address's count
/// change asks the store again. Only a hint; the waiter also gives up waiting after a few seconds and asks anyway.
#[derive(Default)]
struct Arrivals {
    /// address -> (arrivals counted, waiters now open). An entry exists only while someone waits on it.
    seen: Mutex<HashMap<String, (u64, usize)>>,
    bell: Condvar,
}

/// Waits that may be open at once; the rest of the connections stay for sends, claims and finishes, so a crowd of idle
/// consumers cannot keep the sends that would wake them from being accepted.
const MAX_WAITERS: usize = 128;

/// The longest a waiter sleeps without asking the store again. A task that came in through this copy of the service rings the
/// bell and wakes its waiters at once; one that came in any other way (another copy, a person with psql) is seen within this.
/// There is no `NOTIFY`: see step 6.
const WAIT_RECHECK: Duration = Duration::from_secs(1);

type Reply = (u16, String);

struct Work {
    job: Job,
    reply: SyncSender<Reply>,
}

fn main() {
    let cfg = Arc::new(config());
    let listener = TcpListener::bind(&cfg.listen).unwrap_or_else(|e| die(&format!("cannot listen on {}: {e}", cfg.listen)));
    // A database that loses accepted tasks in a crash is refused before the first request, not discovered after one.
    // (A database that is simply down is not a reason to refuse to start: each call connects again.)
    if let Err(StoreError::Refused(why)) = Store::connect(&cfg.db) {
        die(&why);
    }
    eprintln!("raventree-service: listening on {}", cfg.listen);
    let arrivals = Arc::new(Arrivals::default());
    let (tx, rx) = sync_channel::<Work>(cfg.threads * 4);
    let rx = Arc::new(Mutex::new(rx));
    for _ in 0..cfg.threads {
        let (rx, db) = (rx.clone(), cfg.db.clone());
        let arrivals = arrivals.clone();
        std::thread::spawn(move || database_worker(&rx, &db, &arrivals));
    }
    let (db, a) = (cfg.db.clone(), arrivals.clone());
    std::thread::spawn(move || expire_forever(&db, &a));
    let live = Arc::new(AtomicUsize::new(0));
    for conn in listener.incoming() {
        let Ok(conn) = conn else { continue };
        if live.fetch_add(1, Ordering::SeqCst) >= MAX_CONNECTIONS {
            live.fetch_sub(1, Ordering::SeqCst);
            continue; // dropped: closed without an answer
        }
        let (cfg, tx, live, arrivals) = (cfg.clone(), tx.clone(), live.clone(), arrivals.clone());
        std::thread::spawn(move || {
            handle(conn, &cfg, &tx, &arrivals);
            live.fetch_sub(1, Ordering::SeqCst);
        });
    }
}

// ---- database side -----------------------------------------------------------------------------------

fn database_worker(rx: &Mutex<Receiver<Work>>, db: &str, arrivals: &Arrivals) {
    let mut store: Option<Store> = None;
    loop {
        let Ok(work) = rx.lock().unwrap().recv() else { return };
        // who may now have something to claim, if this call is accepted: the address a task was sent to, and the addresses of a
        // finish's follow-ups
        let rings: Vec<String> = match &work.job {
            Job::Send(q) => vec![q.address.uuid().to_string()],
            Job::Finish(q) => q.follow_ups.tasks().iter().map(|t| t.address.uuid().to_string()).collect(),
            _ => vec![],
        };
        let r = step(&mut store, db, |s| match work.job {
            Job::Health => s.expire(0).map(|_| json(&"ok")),
            Job::Send(q) => s.send(&q).map(|a| json(&a)),
            Job::Claim(q) => s.claim(&q).map(|a| json(&a)),
            Job::Renew(q) => s.renew(&q).map(|a| json(&a)),
            Job::Finish(q) => s.finish(&q).map(|a| json(&a)),
            Job::Lookup(q) => s.lookup(&q).map(|a| json(&a)),
            Job::Peek(q) => s.peek(&q).map(|a| json(&a)),
            Job::Recall(q) => s.recall(&q).map(|a| json(&a)),
            Job::Ready(q) => s.ready(&q).map(|a| json(&a)),
            Job::Issue(q) => {
                let (address, secret) = (q.address.unwrap_or_else(Address::random), Secret::random());
                s.issue(address, &secret).map(|_| json(&Issued { address, secret }))
            }
        });
        if r.is_ok() {
            rings.iter().for_each(|a| ring(arrivals, Some(a)));
        }
        let _ = work.reply.send(match r {
            Ok(body) => (200, body),
            Err(StoreError::Refused(m)) => (422, error_body(&m)),
            Err(StoreError::Unavailable(m)) => {
                eprintln!("raventree-service: {m}");
                (503, error_body("the store is unavailable; the call may or may not have happened"))
            }
        });
    }
}

fn json(a: &impl Serialize) -> String {
    serde_json::to_string(a).expect("answers serialize")
}

fn error_body(msg: &str) -> String {
    json(&ErrorBody { error: msg.to_string() })
}

/// Expire what is due, in batches; many copies may do this at once (each takes different rows).
/// How often a running service looks again at the database's durability settings.
const DURABILITY_RECHECK: Duration = Duration::from_secs(10);

fn expire_forever(db: &str, arrivals: &Arrivals) {
    let mut store: Option<Store> = None;
    let mut last_look = std::time::Instant::now();
    loop {
        // The settings that keep an accepted task through a crash can be changed under open connections (a reload), so
        // they are looked at again now and then, not only when a connection is made. A service that finds them weak stops.
        if last_look.elapsed() >= DURABILITY_RECHECK {
            last_look = std::time::Instant::now();
            if let Err(StoreError::Refused(why)) =
                step(&mut store, db, |s| s.check_durability().map(|_| ExpireResult::Expired { count: 0 }))
            {
                eprintln!("raventree-service: stopping: {why}");
                std::process::exit(2);
            }
        }
        let pause = match step(&mut store, db, |s| s.expire(100)) {
            Ok(ExpireResult::Expired { count }) if count >= 100 => {
                ring(arrivals, None);
                Duration::ZERO
            }
            Ok(ExpireResult::Expired { count }) if count > 0 => {
                ring(arrivals, None); // each expiry is a notice at some address
                Duration::from_millis(200)
            }
            Ok(_) => Duration::from_millis(200),
            Err(e) => {
                eprintln!("raventree-service: expire: {e}");
                Duration::from_secs(1)
            }
        };
        std::thread::sleep(pause);
    }
}

fn ring(a: &Arrivals, address: Option<&str>) {
    let mut seen = a.seen.lock().unwrap();
    match address {
        Some(addr) => {
            if let Some(e) = seen.get_mut(addr) {
                e.0 += 1;
            }
        }
        None => seen.values_mut().for_each(|e| e.0 += 1),
    }
    a.bell.notify_all();
}

/// Run `f` on this thread's connection, connecting first if there is none. A connection that
/// failed is dropped, so the next call starts clean.
fn step<A>(store: &mut Option<Store>, db: &str, f: impl FnOnce(&mut Store) -> Result<A, StoreError>) -> Result<A, StoreError> {
    if store.as_ref().is_none_or(|s| !s.is_open()) {
        *store = Some(Store::connect(db)?);
    }
    let r = f(store.as_mut().expect("just connected"));
    if matches!(r, Err(StoreError::Unavailable(_))) {
        *store = None;
    }
    r
}

// ---- the wire ------------------------------------------------------------------------------------------

struct Request {
    method: String,
    path: String,
    bearer: Option<Vec<u8>>,
    body: Vec<u8>,
}

fn handle(mut conn: TcpStream, cfg: &Config, tx: &SyncSender<Work>, arrivals: &Arrivals) {
    let _ = conn.set_write_timeout(Some(WRITE_TIMEOUT));
    let _ = conn.set_nodelay(true);
    let (code, body) = match read_request(&mut conn) {
        Ok(req) => route(req, cfg, tx, arrivals),
        Err((code, msg)) => (code, error_body(msg)),
    };
    let reason = match code {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        413 => "Payload Too Large",
        422 => "Unprocessable Entity",
        _ => "Error",
    };
    let head = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    // One write, so the answer is one packet (two small writes meet Nagle's delay and a 40 ms wait).
    let mut answer = head.into_bytes();
    answer.extend_from_slice(body.as_bytes());
    let _ = conn.write_all(&answer);
    let _ = conn.shutdown(Shutdown::Both);
}

/// Read one request, all of it, within the deadline. Anything unusual is refused rather than guessed
/// at: no chunked bodies, no repeated lengths, no keep-alive.
fn read_request(conn: &mut TcpStream) -> Result<Request, (u16, &'static str)> {
    let deadline = Instant::now() + READ_DEADLINE;
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let mut fill = |conn: &mut TcpStream, buf: &mut Vec<u8>| -> Result<(), (u16, &'static str)> {
        let left = deadline.checked_duration_since(Instant::now()).ok_or((400, "the request was too slow"))?;
        conn.set_read_timeout(Some(left)).map_err(|_| (400, "bad connection"))?;
        match conn.read(&mut chunk) {
            Ok(0) | Err(_) => Err((400, "the request was cut short or too slow")),
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                Ok(())
            }
        }
    };
    let split = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i;
        }
        if buf.len() > MAX_HEAD {
            return Err((400, "request head too large"));
        }
        fill(conn, &mut buf)?;
    };
    let head = String::from_utf8(buf[..split].to_vec()).map_err(|_| (400, "request head is not text"))?;
    let mut lines = head.split("\r\n");
    let mut first = lines.next().unwrap_or("").split(' ');
    let (method, target, version) = (first.next().unwrap_or(""), first.next().unwrap_or(""), first.next().unwrap_or(""));
    if !version.starts_with("HTTP/1.") || target.is_empty() {
        return Err((400, "not an HTTP/1 request"));
    }
    let (mut length, mut bearer) = (None, None);
    for line in lines {
        let (name, value) = line.split_once(':').ok_or((400, "bad header"))?;
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "content-length" if length.is_some() => return Err((400, "two content-lengths")),
            "content-length" => length = Some(value.parse::<usize>().map_err(|_| (400, "bad content-length"))?),
            "transfer-encoding" => return Err((400, "transfer-encoding is not accepted")),
            "authorization" => bearer = value.strip_prefix("Bearer ").map(|t| t.as_bytes().to_vec()),
            _ => {}
        }
    }
    let length = length.unwrap_or(0);
    if length > MAX_BODY {
        return Err((413, "request too large"));
    }
    let mut body = buf[split + 4..].to_vec();
    while body.len() < length {
        fill(conn, &mut body)?;
    }
    body.truncate(length);
    Ok(Request { method: method.to_string(), path: target.split('?').next().unwrap_or("").to_string(), bearer, body })
}

fn route(req: Request, cfg: &Config, tx: &SyncSender<Work>, arrivals: &Arrivals) -> Reply {
    fn parse<Q: DeserializeOwned>(body: &[u8], make: fn(Q) -> Job) -> Result<Job, Reply> {
        // Everything the types forbid is refused here, before the database is asked.
        serde_json::from_slice(body).map(make).map_err(|e| (400, error_body(&e.to_string())))
    }
    let job = match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/v1/health") => Ok(Job::Health),
        ("POST", "/v1/send") => parse(&req.body, Job::Send),
        ("POST", "/v1/claim") => parse(&req.body, Job::Claim),
        ("POST", "/v1/renew") => parse(&req.body, Job::Renew),
        ("POST", "/v1/finish") => parse(&req.body, Job::Finish),
        ("POST", "/v1/lookup") => parse(&req.body, Job::Lookup),
        ("POST", "/v1/peek") => parse(&req.body, Job::Peek),
        ("POST", "/v1/recall") => parse(&req.body, Job::Recall),
        ("POST", "/v1/ready") => parse(&req.body, Job::Ready),
        ("POST", "/v1/wait") => return wait(&req.body, tx, arrivals),
        ("POST", "/v1/admin/issue") => match (&cfg.admin_token, &req.bearer) {
            (Some(t), Some(given)) if same(t, given) => parse(&req.body, Job::Issue),
            _ => Err((403, error_body("admin token missing or wrong"))),
        },
        _ => Err((404, error_body("no such endpoint"))),
    };
    let job = match job {
        Ok(j) => j,
        Err(reply) => return reply,
    };
    ask(job, tx)
}

fn ask(job: Job, tx: &SyncSender<Work>) -> Reply {
    ask_within(job, tx, Duration::from_secs(60))
}

fn ask_within(job: Job, tx: &SyncSender<Work>, limit: Duration) -> Reply {
    let (reply, wait) = sync_channel(1);
    if tx.try_send(Work { job, reply }).is_err() {
        return (503, error_body("busy; try again"));
    }
    wait.recv_timeout(limit).unwrap_or((503, error_body("no answer from the store in time; the call may or may not have happened")))
}

/// `ready`, held back until something can be claimed, the time the store names for the next one, or the limit. This
/// thread sleeps, not a database connection: each look is one short call through the pool.
fn wait(body: &[u8], tx: &SyncSender<Work>, arrivals: &Arrivals) -> Reply {
    let q: WaitReq = match serde_json::from_slice(body) {
        Ok(q) => q,
        Err(e) => return (400, error_body(&e.to_string())),
    };
    if !(1..=30).contains(&q.seconds) {
        return (400, error_body("seconds must be 1 to 30"));
    }
    let key = q.address.uuid().to_string();
    let end = Instant::now() + Duration::from_secs(q.seconds as u64);
    {
        let mut seen = arrivals.seen.lock().unwrap();
        if seen.values().map(|e| e.1).sum::<usize>() >= MAX_WAITERS {
            return (503, error_body("too many waits are open; ask again soon"));
        }
        seen.entry(key.clone()).or_default().1 += 1;
    }
    let out = wait_loop(&q, &key, end, tx, arrivals);
    let mut seen = arrivals.seen.lock().unwrap();
    if let Some(e) = seen.get_mut(&key) {
        e.1 -= 1;
        if e.1 == 0 {
            seen.remove(&key);
        }
    }
    out
}

fn wait_loop(q: &WaitReq, key: &str, end: Instant, tx: &SyncSender<Work>, arrivals: &Arrivals) -> Reply {
    loop {
        // take the count before asking, so an arrival between the question and the sleep is not missed
        let before = arrivals.seen.lock().unwrap().get(key).map_or(0, |e| e.0);
        // the look may not outlast the wait: one second more than what is left, at least
        let limit = end.saturating_duration_since(Instant::now()).max(Duration::from_secs(1)) + Duration::from_secs(1);
        let (code, text) = ask_within(Job::Ready(ReadyReq { address: q.address, secret: q.secret.clone() }), tx, limit);
        let left = end.saturating_duration_since(Instant::now());
        let next = match serde_json::from_str::<ReadyResult>(&text) {
            Ok(ReadyResult::Ready { ready: 0, next_in, .. }) if code == 200 => next_in,
            _ => return (code, text),
        };
        if left.is_zero() {
            return (code, text);
        }
        let mut sleep = left.min(WAIT_RECHECK);
        if let Some(gap) = next {
            // the store's clock, not ours: only the length of the gap is used, never the time itself
            sleep = sleep.min(Duration::from_micros(gap + 1000));
        }
        let seen = arrivals.seen.lock().unwrap();
        let _ = arrivals.bell.wait_timeout_while(seen, sleep, |m| m.get(key).map_or(0, |e| e.0) == before);
    }
}

/// Compare every byte, so the time taken does not say how much matched.
fn same(token: &[u8], given: &[u8]) -> bool {
    if token.is_empty() {
        return false;
    }
    let mut diff = (given.len() != token.len()) as u8;
    for (i, t) in token.iter().enumerate() {
        diff |= given.get(i).copied().unwrap_or(0) ^ t;
    }
    diff == 0
}
