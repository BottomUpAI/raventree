//! The collector: claims expiry notices, writes each down in its own file, then finishes it.
//! `run` kills this process with SIGKILL several times; it is written to be killed at any line.

use crate::Opts;
use raventree_client::{Client, Error};
use raventree_types::*;
use std::fs::OpenOptions;
use std::io::Write;
use std::time::{Duration, Instant};

pub fn run(o: &Opts) -> i32 {
    let services: Vec<String> = o.req("services").split(',').map(String::from).collect();
    let address = Address::from_uuid(o.req("address").parse().expect("address"));
    let secret = Secret::from_hex(&std::env::var("RV_SECRET").expect("RV_SECRET")).expect("secret");
    let mut book = OpenOptions::new()
        .create(true)
        .append(true)
        .open(o.req("ledger"))
        .expect("ledger file");
    let client = Client::new(services, Duration::from_secs(3));
    let claim = ClaimReq {
        address,
        secret: secret.clone(),
        lease: Lease::new(5).unwrap(),
    };
    loop {
        match client.claim(&claim) {
            Ok(ClaimResult::Claimed { task }) => {
                if let Ok(n) = serde_json::from_value::<Notice>(task.data.json().clone()) {
                    // Written down before it is finished: a kill in between means the notice is
                    // delivered again, never that it goes unrecorded.
                    let line = format!("N {} {} {}\n", n.expired, task.id, Timestamp::local_now().micros());
                    book.write_all(line.as_bytes()).expect("write ledger");
                }
                let fin = FinishReq {
                    address,
                    secret: secret.clone(),
                    id: task.id,
                    attempt: task.attempt,
                    result: Payload::empty(),
                    follow_ups: FollowUps::default(),
                };
                let start = Instant::now();
                loop {
                    match client.finish(&fin) {
                        Err(Error::Unreachable(_)) if start.elapsed() < Duration::from_secs(60) => {
                            std::thread::sleep(Duration::from_millis(100))
                        }
                        _ => break,
                    }
                }
            }
            Ok(ClaimResult::Empty) => std::thread::sleep(Duration::from_millis(20)),
            _ => std::thread::sleep(Duration::from_millis(100)),
        }
    }
}
