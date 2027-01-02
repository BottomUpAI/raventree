//! A first task, start to finish, against a running service.
//!
//!   cargo run -p raventree-client --example first_task -- 127.0.0.1:8480 ADMIN_TOKEN_FILE
//!
//! It makes two addresses (the admin token is the operator's; a worker never has it), sends a task that
//! starts in two seconds, waits for it, claims it for a short time, renews, finishes; then sends a task with a
//! one-second life that nobody claims, and collects its expiry notice.
//!
//! The rule to take from it: a claim is not safe to repeat blindly. If its answer is lost, a task may be
//! held for the whole lease by a worker that never saw it. So claim short, save what you got, then renew.

use raventree_client::{Client, Error};
use raventree_types::*;
use serde_json::json;
use std::time::Duration;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 3 {
        eprintln!("usage: first_task HOST:PORT ADMIN_TOKEN_FILE");
        std::process::exit(2);
    }
    let token = std::fs::read_to_string(&args[2]).expect("read the admin token file").trim().to_string();
    // The client's timeout must be longer than any `wait`, or the client gives up first.
    let c = Client::new(vec![args[1].clone()], Duration::from_secs(40));
    let ok = |what: &str, e: Error| -> ! { panic!("{what}: {e}") };

    let work = c.issue(&token, None).unwrap_or_else(|e| ok("issue", e));
    let expiry = c.issue(&token, None).unwrap_or_else(|e| ok("issue", e));

    // 1. Send. The id is yours, so sending it again after a lost answer is safe: it says AlreadyAccepted.
    let task = NewTask {
        id: TaskId::random(),
        address: work.address,
        start: Start::In(Delay::new(2).unwrap()),
        lifetime: Lifetime::new(60).unwrap(),
        expiry_address: expiry.address,
        data: Payload::new(json!({"say": "hello"})).unwrap(),
        receipt: Receipt::random(),
        existing: None,
    };
    let sent = c.send_until_answered(&task, Duration::from_secs(30)).unwrap_or_else(|e| ok("send", e));
    println!("send: {sent:?}");

    // 2. Wait until something can be claimed (up to 20 seconds). Nothing is claimed by waiting.
    let w = WaitReq { address: work.address, secret: work.secret.clone(), seconds: 20 };
    println!("wait: {:?}", c.wait(&w).unwrap_or_else(|e| ok("wait", e)));

    // 3. Claim short. Save the answer before doing anything else.
    let claim = ClaimReq { address: work.address, secret: work.secret.clone(), lease: Lease::new(5).unwrap() };
    let got = match c.claim(&claim).unwrap_or_else(|e| ok("claim", e)) {
        ClaimResult::Claimed { task } => task,
        other => panic!("expected a task, got {other:?}"),
    };
    println!("claimed {} attempt {} data {:?}", got.id, got.attempt.get(), got.data);

    // 4. Renew for as long as the work needs. `Late` means the lease already ended: the task may be another
    //    worker's now, so stop; `lookup` afterwards says what became of it.
    let renew =
        RenewReq { address: work.address, secret: work.secret.clone(), id: got.id, attempt: got.attempt, lease: Lease::new(60).unwrap() };
    println!("renew: {:?}", c.renew(&renew).unwrap_or_else(|e| ok("renew", e)));

    // 5. Finish, with what came of it. Repeating a finish says AlreadyFinished. Side effects you cause before
    //    finishing can happen twice if the lease is lost first: make them safe to repeat.
    let fin = FinishReq {
        address: work.address,
        secret: work.secret.clone(),
        id: got.id,
        attempt: got.attempt,
        result: Payload::new(json!({"done": true})).unwrap(),
        follow_ups: FollowUps::default(),
    };
    println!("finish: {:?}", c.finish(&fin).unwrap_or_else(|e| ok("finish", e)));

    // 6. What the sender sees: the task, and what it was finished with.
    let look = LookupReq { id: task.id, receipt: task.receipt.clone() };
    println!("recall: {:?}", c.recall(&look).unwrap_or_else(|e| ok("recall", e)));

    // 7. A task nobody claims expires, and a notice (carrying the task's id, its address and its attempt count, not its data) goes to its expiry address.
    let lost = NewTask {
        id: TaskId::random(),
        address: work.address,
        start: Start::Now,
        lifetime: Lifetime::new(1).unwrap(),
        expiry_address: expiry.address,
        data: Payload::new(json!({"say": "nobody comes"})).unwrap(),
        receipt: Receipt::random(),
        existing: None,
    };
    c.send_until_answered(&lost, Duration::from_secs(30)).unwrap_or_else(|e| ok("send", e));
    let w = WaitReq { address: expiry.address, secret: expiry.secret.clone(), seconds: 20 };
    println!("wait for the notice: {:?}", c.wait(&w).unwrap_or_else(|e| ok("wait", e)));
    let claim = ClaimReq { address: expiry.address, secret: expiry.secret.clone(), lease: Lease::new(5).unwrap() };
    println!("notice: {:?}", c.claim(&claim).unwrap_or_else(|e| ok("claim", e)));
}
