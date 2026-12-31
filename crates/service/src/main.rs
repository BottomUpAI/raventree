//! The Raventree service. It alone touches the database. It keeps no state of its own, so any
//! number of copies can run against one database, and every copy also expires due tasks.
//!
//!     raventree-service --listen 127.0.0.1:8480 --db "host=... user=... dbname=..." \
//!                       [--admin-token-file PATH] [--threads 16]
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
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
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

fn config() -> Config {
    let mut args = std::env::args().skip(1);
    let (mut listen, mut db, mut token_file, mut threads) = (None, None, None, 16);
    while let Some(flag) = args.next() {
        let value = args.next().unwrap_or_else(|| die(&format!("{flag} needs a value")));
        match flag.as_str() {
            "--listen" => listen = Some(value),
            "--db" => db = Some(value),
            "--admin-token-file" => token_file = Some(value),
            "--threads" => threads = value.parse().unwrap_or_else(|_| die("--threads is a number")),
            _ => die(&format!("unknown flag {flag}")),
        }
    }
    let admin_token = token_file.map(|f| {
        let t = std::fs::read_to_string(&f).unwrap_or_else(|e| die(&format!("cannot read {f}: {e}")));
        t.trim().as_bytes().to_vec()
    });
    Config {
        listen: listen.unwrap_or_else(|| die("--listen is required")),
        db: db.unwrap_or_else(|| die("--db is required")),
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
    Issue(IssueReq),
}

type Reply = (u16, String);

struct Work {
    job: Job,
    reply: SyncSender<Reply>,
}

fn main() {
    let cfg = Arc::new(config());
    let listener = TcpListener::bind(&cfg.listen).unwrap_or_else(|e| die(&format!("cannot listen on {}: {e}", cfg.listen)));
    eprintln!("raventree-service: listening on {}", cfg.listen);
    let (tx, rx) = sync_channel::<Work>(cfg.threads * 4);
    let rx = Arc::new(Mutex::new(rx));
    for _ in 0..cfg.threads {
        let (rx, db) = (rx.clone(), cfg.db.clone());
        std::thread::spawn(move || database_worker(&rx, &db));
    }
    let db = cfg.db.clone();
    std::thread::spawn(move || expire_forever(&db));
    let live = Arc::new(AtomicUsize::new(0));
    for conn in listener.incoming() {
        let Ok(conn) = conn else { continue };
        if live.fetch_add(1, Ordering::SeqCst) >= MAX_CONNECTIONS {
            live.fetch_sub(1, Ordering::SeqCst);
            continue; // dropped: closed without an answer
        }
        let (cfg, tx, live) = (cfg.clone(), tx.clone(), live.clone());
        std::thread::spawn(move || {
            handle(conn, &cfg, &tx);
            live.fetch_sub(1, Ordering::SeqCst);
        });
    }
}

// ---- database side -----------------------------------------------------------------------------------

fn database_worker(rx: &Mutex<Receiver<Work>>, db: &str) {
    let mut store: Option<Store> = None;
    loop {
        let Ok(work) = rx.lock().unwrap().recv() else { return };
        let r = step(&mut store, db, |s| match work.job {
            Job::Health => s.expire(0).map(|_| json(&"ok")),
            Job::Send(q) => s.send(&q).map(|a| json(&a)),
            Job::Claim(q) => s.claim(&q).map(|a| json(&a)),
            Job::Renew(q) => s.renew(&q).map(|a| json(&a)),
            Job::Finish(q) => s.finish(&q).map(|a| json(&a)),
            Job::Lookup(q) => s.lookup(&q).map(|a| json(&a)),
            Job::Issue(q) => {
                let (address, secret) = (q.address.unwrap_or_else(Address::random), Secret::random());
                s.issue(address, &secret).map(|_| json(&Issued { address, secret }))
            }
        });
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
fn expire_forever(db: &str) {
    let mut store: Option<Store> = None;
    loop {
        let pause = match step(&mut store, db, |s| s.expire(100)) {
            Ok(ExpireResult::Expired { count }) if count >= 100 => Duration::ZERO,
            Ok(_) => Duration::from_millis(200),
            Err(e) => {
                eprintln!("raventree-service: expire: {e}");
                Duration::from_secs(1)
            }
        };
        std::thread::sleep(pause);
    }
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

fn handle(mut conn: TcpStream, cfg: &Config, tx: &SyncSender<Work>) {
    let _ = conn.set_write_timeout(Some(WRITE_TIMEOUT));
    let _ = conn.set_nodelay(true);
    let (code, body) = match read_request(&mut conn) {
        Ok(req) => route(req, cfg, tx),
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

fn route(req: Request, cfg: &Config, tx: &SyncSender<Work>) -> Reply {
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
    let (reply, wait) = sync_channel(1);
    if tx.try_send(Work { job, reply }).is_err() {
        return (503, error_body("busy; try again"));
    }
    wait.recv_timeout(Duration::from_secs(60))
        .unwrap_or((503, error_body("no answer from the store in time; the call may or may not have happened")))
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
