//! The Raventree service. It alone touches the database. It keeps no state of its own, so any
//! number of copies can run against one database, and every copy also expires due tasks.
//!
//!     raventree-service --listen 127.0.0.1:8480 --db "host=... user=... dbname=..." \
//!                       [--admin-token-file PATH] [--threads 16]
//!
//! The admin token (a file, so it is not on the command line) is for `POST /v1/admin/issue` only.
//! The service speaks plain HTTP: put it on a private network or behind a TLS proxy.

use raventree_store::{Error as StoreError, Store};
use raventree_types::*;
use serde::{de::DeserializeOwned, Serialize};
use std::io::Read;
use std::sync::Arc;
use std::time::Duration;
use tiny_http::{Header, Method, Request, Response, Server};

const MAX_BODY: u64 = 2 * 1024 * 1024;

struct Config {
    listen: String,
    db: String,
    admin_token: Option<Vec<u8>>,
    threads: usize,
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

fn die(msg: &str) -> ! {
    eprintln!("raventree-service: {msg}");
    std::process::exit(2)
}

fn main() {
    let cfg = Arc::new(config());
    let server = Arc::new(Server::http(&cfg.listen).unwrap_or_else(|e| die(&format!("cannot listen on {}: {e}", cfg.listen))));
    eprintln!("raventree-service: listening on {}", cfg.listen);
    let mut handles = vec![];
    for _ in 0..cfg.threads {
        let (server, cfg) = (server.clone(), cfg.clone());
        handles.push(std::thread::spawn(move || serve(&server, &cfg)));
    }
    let cfg2 = cfg.clone();
    handles.push(std::thread::spawn(move || expire_forever(&cfg2.db)));
    for h in handles {
        let _ = h.join();
    }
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

fn serve(server: &Server, cfg: &Config) {
    let mut store: Option<Store> = None;
    loop {
        let Ok(mut req) = server.recv() else { return };
        let path = req.url().split('?').next().unwrap_or("").to_string();
        let method = req.method().clone();
        let (code, body) = match (method, path.as_str()) {
            (Method::Get, "/v1/health") => answer(step(&mut store, &cfg.db, |s| s.expire(0)).map(|_| "ok")),
            (Method::Post, "/v1/send") => op(&mut req, &mut store, &cfg.db, |s, q: NewTask| s.send(&q)),
            (Method::Post, "/v1/claim") => op(&mut req, &mut store, &cfg.db, |s, q: ClaimReq| s.claim(&q)),
            (Method::Post, "/v1/renew") => op(&mut req, &mut store, &cfg.db, |s, q: RenewReq| s.renew(&q)),
            (Method::Post, "/v1/finish") => op(&mut req, &mut store, &cfg.db, |s, q: FinishReq| s.finish(&q)),
            (Method::Post, "/v1/lookup") => op(&mut req, &mut store, &cfg.db, |s, q: LookupReq| s.lookup(&q)),
            (Method::Post, "/v1/admin/issue") => match &cfg.admin_token {
                Some(t) if bearer_matches(&req, t) => op(&mut req, &mut store, &cfg.db, |s, q: IssueReq| {
                    let (address, secret) = (q.address.unwrap_or_else(Address::random), Secret::random());
                    s.issue(address, &secret).map(|_| Issued { address, secret })
                }),
                _ => (403, error_body("admin token missing or wrong")),
            },
            _ => (404, error_body("no such endpoint")),
        };
        let json = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).expect("static header");
        let _ = req.respond(Response::from_string(body).with_status_code(code).with_header(json));
    }
}

fn op<Q: DeserializeOwned, A: Serialize>(
    req: &mut Request,
    store: &mut Option<Store>,
    db: &str,
    f: impl FnOnce(&mut Store, Q) -> Result<A, StoreError>,
) -> (u16, String) {
    let mut raw = Vec::new();
    if req.as_reader().take(MAX_BODY + 1).read_to_end(&mut raw).is_err() {
        return (400, error_body("cannot read the request"));
    }
    if raw.len() as u64 > MAX_BODY {
        return (413, error_body("request too large"));
    }
    // Everything the types forbid is refused here, before the database is asked.
    let q: Q = match serde_json::from_slice(&raw) {
        Ok(q) => q,
        Err(e) => return (400, error_body(&e.to_string())),
    };
    answer(step(store, db, |s| f(s, q)))
}

fn answer<A: Serialize>(r: Result<A, StoreError>) -> (u16, String) {
    match r {
        Ok(a) => (200, serde_json::to_string(&a).expect("answers serialize")),
        Err(StoreError::Refused(m)) => (422, error_body(&m)),
        Err(StoreError::Unavailable(m)) => {
            eprintln!("raventree-service: {m}");
            (503, error_body("the store is unavailable; the call may or may not have happened"))
        }
    }
}

fn error_body(msg: &str) -> String {
    serde_json::to_string(&ErrorBody { error: msg.to_string() }).expect("errors serialize")
}

fn bearer_matches(req: &Request, token: &[u8]) -> bool {
    let given = req
        .headers()
        .iter()
        .find(|h| h.field.equiv("Authorization"))
        .and_then(|h| h.value.as_str().strip_prefix("Bearer ").map(|t| t.as_bytes().to_vec()));
    // Compare every byte, so the time taken does not say how much matched.
    match given {
        Some(g) if !token.is_empty() => {
            let mut diff = (g.len() != token.len()) as u8;
            for (i, t) in token.iter().enumerate() {
                diff |= g.get(i).copied().unwrap_or(0) ^ t;
            }
            diff == 0
        }
        _ => false,
    }
}
