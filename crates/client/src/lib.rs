//! A client for the Raventree service. A few lines of HTTP/1.1 over a socket, so that using
//! Raventree adds no HTTP stack to a build. Give it every copy of the service you know of; a call
//! that fails to get an answer from one goes to the next.
//!
//! A call that got no answer may still have happened. Most operations are safe to repeat: send (same
//! task, same id) says `AlreadyAccepted`; finish says `AlreadyFinished`; lookup, recall, peek and ready
//! only look. [`Client::send_until_answered`] does that repeating for sends.
//!
//! **Claim is not safe to repeat blindly.** If the answer is lost, the task is held by a claim you never
//! saw, and it comes back only when that lease runs out. So claim for a few seconds, save what you got,
//! then renew for as long as the work needs. A renew or finish answered `Late` means the lease had
//! already ended: the task may be another worker's now, so stop and `lookup` to see what became of it.
//! A worker's side effects happen at least once: make them safe to repeat.
//!
//! A first task, end to end: `examples/first_task.rs`.

use raventree_types::*;
use serde::{de::DeserializeOwned, Serialize};
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub enum Error {
    /// No copy of the service gave an answer. The call may or may not have happened.
    Unreachable(String),
    /// The service refused the request (4xx). Repeating it will not help.
    Refused(String),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Unreachable(m) => write!(f, "no answer: {m}"),
            Error::Refused(m) => write!(f, "refused: {m}"),
        }
    }
}
impl std::error::Error for Error {}

pub struct Client {
    services: Vec<String>,
    timeout: Duration,
    next: AtomicUsize,
}

impl Client {
    /// `services` are `host:port` strings.
    pub fn new(services: Vec<String>, timeout: Duration) -> Client {
        assert!(!services.is_empty(), "a client needs at least one service");
        Client { services, timeout, next: AtomicUsize::new(0) }
    }

    pub fn send(&self, t: &NewTask) -> Result<SendResult, Error> {
        self.post("/v1/send", t, None)
    }
    pub fn claim(&self, r: &ClaimReq) -> Result<ClaimResult, Error> {
        self.post("/v1/claim", r, None)
    }
    pub fn renew(&self, r: &RenewReq) -> Result<RenewResult, Error> {
        self.post("/v1/renew", r, None)
    }
    pub fn finish(&self, r: &FinishReq) -> Result<FinishResult, Error> {
        self.post("/v1/finish", r, None)
    }
    pub fn lookup(&self, r: &LookupReq) -> Result<LookupResult, Error> {
        self.post("/v1/lookup", r, None)
    }
    /// Read back a task this sender sent, data and all, by its receipt.
    pub fn recall(&self, r: &LookupReq) -> Result<RecallResult, Error> {
        self.post("/v1/recall", r, None)
    }
    /// The live tasks at an address, without claiming any (needs the address's secret).
    pub fn peek(&self, r: &PeekReq) -> Result<PeekResult, Error> {
        self.post("/v1/peek", r, None)
    }
    /// How many tasks an address can claim now, and when the next becomes claimable.
    pub fn ready(&self, r: &ReadyReq) -> Result<ReadyResult, Error> {
        self.post("/v1/ready", r, None)
    }
    /// As `ready`, but the service holds its answer until something is claimable or `seconds` pass. The client's
    /// own timeout must be longer than `seconds`, or this gives up first (an `Unreachable`, and the call is safe to repeat).
    pub fn wait(&self, r: &WaitReq) -> Result<ReadyResult, Error> {
        self.post("/v1/wait", r, None)
    }
    /// Operator: make an address (or give `address` a new secret).
    pub fn issue(&self, admin_token: &str, address: Option<Address>) -> Result<Issued, Error> {
        self.post("/v1/admin/issue", &IssueReq { address }, Some(admin_token))
    }

    /// Send, and if no answer comes, send the very same task again until one does or `patience`
    /// runs out. Sound because a repeat of an accepted send is answered `AlreadyAccepted`.
    pub fn send_until_answered(&self, t: &NewTask, patience: Duration) -> Result<SendResult, Error> {
        let start = Instant::now();
        loop {
            match self.send(t) {
                Err(Error::Unreachable(m)) if start.elapsed() >= patience => return Err(Error::Unreachable(m)),
                Err(Error::Unreachable(_)) => std::thread::sleep(Duration::from_millis(100)),
                other => return other,
            }
        }
    }

    fn post<Q: Serialize, A: DeserializeOwned>(&self, path: &str, body: &Q, bearer: Option<&str>) -> Result<A, Error> {
        let body = serde_json::to_vec(body).expect("requests serialize");
        let first = self.next.fetch_add(1, Ordering::Relaxed);
        let mut last = String::new();
        for i in 0..self.services.len() {
            let svc = &self.services[(first + i) % self.services.len()];
            match self.once(svc, path, &body, bearer) {
                Ok((200, bytes)) => {
                    return serde_json::from_slice(&bytes).map_err(|e| Error::Unreachable(format!("{svc}: unreadable answer: {e}")))
                }
                Ok((code, bytes)) if (400..500).contains(&code) => {
                    return Err(Error::Refused(format!("{code}: {}", String::from_utf8_lossy(&bytes))))
                }
                Ok((code, _)) => last = format!("{svc}: status {code}"),
                Err(e) => last = format!("{svc}: {e}"),
            }
        }
        Err(Error::Unreachable(last))
    }

    fn once(&self, svc: &str, path: &str, body: &[u8], bearer: Option<&str>) -> std::io::Result<(u16, Vec<u8>)> {
        let addr = svc.to_socket_addrs()?.next().ok_or_else(|| std::io::Error::other("no address"))?;
        let mut s = TcpStream::connect_timeout(&addr, self.timeout)?;
        s.set_read_timeout(Some(self.timeout))?;
        s.set_write_timeout(Some(self.timeout))?;
        s.set_nodelay(true)?;
        let auth = bearer.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
        let head = format!("POST {path} HTTP/1.1\r\nHost: raventree\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{auth}\r\n", body.len());
        s.write_all(head.as_bytes())?;
        s.write_all(body)?;
        let mut raw = Vec::new();
        s.read_to_end(&mut raw)?;
        let bad = |m: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, m.to_string());
        let split = raw.windows(4).position(|w| w == b"\r\n\r\n").ok_or_else(|| bad("answer cut short"))?;
        let head = String::from_utf8_lossy(&raw[..split]).to_string();
        let code: u16 = head.split_whitespace().nth(1).and_then(|c| c.parse().ok()).ok_or_else(|| bad("no status"))?;
        let want: usize = head
            .lines()
            .find_map(|l| {
                l.split_once(':').filter(|(k, _)| k.eq_ignore_ascii_case("content-length")).and_then(|(_, v)| v.trim().parse().ok())
            })
            .ok_or_else(|| bad("no content-length"))?;
        let payload = raw[split + 4..].to_vec();
        if payload.len() != want {
            return Err(bad("answer cut short"));
        }
        Ok((code, payload))
    }
}
