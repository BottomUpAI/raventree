//! The watcher PROTOCOL.md assumes ("What it assumes"), and the only thing in this repository that tells anyone about a dead
//! letter. Nothing in the store does: a dead letter is a row that waits. Run this somewhere other than the service.
//!
//! Each tick it does three things:
//!
//! 1. **Collects what its canary left.** The canary is a task sent to the watcher's own address, living one second, whose expiry
//!    notice goes to the same address. A notice whose task is the canary it is waiting for clears it.
//! 2. **Sends a new canary** if none is waiting. One that has waited longer than `grace` is a finding: nothing is expiring tasks
//!    (or nothing is delivering their notices, or the service is not answering).
//! 3. **Looks at the dead-letter address** (if given its secret) and makes a finding of any dead letter there.
//!
//! A finding is for a person: [`Alarm`] says it. It is said once, and again only after `repeat` has passed while it still holds.

use raventree_client::Client;
use raventree_types::*;
use serde_json::json;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// What the watcher needs of the service. The real one is [`Client`]; a test may use a store directly.
pub trait Door {
    fn send(&mut self, t: &NewTask) -> Result<SendResult, String>;
    fn claim(&mut self, r: &ClaimReq) -> Result<ClaimResult, String>;
    fn finish(&mut self, r: &FinishReq) -> Result<FinishResult, String>;
    fn peek(&mut self, r: &PeekReq) -> Result<PeekResult, String>;
}

impl Door for Client {
    fn send(&mut self, t: &NewTask) -> Result<SendResult, String> {
        Client::send(self, t).map_err(|e| e.to_string())
    }
    fn claim(&mut self, r: &ClaimReq) -> Result<ClaimResult, String> {
        Client::claim(self, r).map_err(|e| e.to_string())
    }
    fn finish(&mut self, r: &FinishReq) -> Result<FinishResult, String> {
        Client::finish(self, r).map_err(|e| e.to_string())
    }
    fn peek(&mut self, r: &PeekReq) -> Result<PeekResult, String> {
        Client::peek(self, r).map_err(|e| e.to_string())
    }
}

/// What the watcher found wrong. Each has a `key` (the same trouble has the same key) and a `say` for a person.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Finding {
    /// Dead letters wait at the dead-letter address: notices that themselves expired, unread.
    DeadLetters { count: u64, first_ids: Vec<String> },
    /// The canary has not come back as a notice within `grace`: expiry is not working, or the notice is not delivered.
    CanaryLate { waited_secs: u64 },
    /// The service did not answer, or refused.
    Unreachable(String),
    /// The secret given for the dead-letter address is wrong, so dead letters cannot be looked at.
    DeadSecretWrong,
    /// The watcher's own address rejects its secret.
    CanarySecretWrong,
}

impl Finding {
    pub fn key(&self) -> &'static str {
        match self {
            Finding::DeadLetters { .. } => "dead-letters",
            Finding::CanaryLate { .. } => "canary-late",
            Finding::Unreachable(_) => "unreachable",
            Finding::DeadSecretWrong => "dead-secret-wrong",
            Finding::CanarySecretWrong => "canary-secret-wrong",
        }
    }
    pub fn say(&self) -> String {
        match self {
            Finding::DeadLetters { count, first_ids } => format!(
                "Raventree: {count} dead letter(s) wait unread (each names a notice that nobody finished within an hour, or that expired unfinished), first: {}. Read them with peek on the dead-letter address.",
                first_ids.join(", ")
            ),
            Finding::CanaryLate { waited_secs } => format!(
                "Raventree: a task meant to expire one second after it was sent has not left a notice after {waited_secs} seconds: expiry or notice delivery is not working."
            ),
            Finding::Unreachable(why) => format!("Raventree: the service did not answer the watcher: {why}"),
            Finding::DeadSecretWrong => "Raventree: the watcher's secret for the dead-letter address is refused; dead letters are not being looked at.".into(),
            Finding::CanarySecretWrong => "Raventree: the watcher's own address refuses its secret; nothing is being watched.".into(),
        }
    }
}

/// Where a finding goes: to a person. The real one runs a program; a test keeps a list.
pub trait Alarm {
    fn say(&mut self, message: &str);
}

pub struct Config {
    /// The watcher's own address, where the canary's notices arrive.
    pub canary: (Address, Secret),
    /// The secret of the dead-letter address, if an operator has issued one (without it dead letters cannot be seen).
    pub dead_secret: Option<Secret>,
    /// How long a canary may take to come back as a notice.
    pub grace: Duration,
    /// How long before the same finding is said again while it still holds.
    pub repeat: Duration,
}
impl Config {
    pub fn new(canary: (Address, Secret), dead_secret: Option<Secret>) -> Config {
        Config { canary, dead_secret, grace: Duration::from_secs(30), repeat: Duration::from_secs(3600) }
    }
}

/// What the watcher remembers between ticks.
#[derive(Default)]
pub struct State {
    waiting: Option<(TaskId, Instant)>,
    /// Set for the second look of a `--once` run: collect what came back, and send nothing new.
    pub no_new_canary: bool,
    said: HashMap<&'static str, Instant>,
}

/// One look. Returns what is wrong now; nothing is said (see [`State::report`]).
pub fn tick(door: &mut dyn Door, cfg: &Config, st: &mut State) -> Vec<Finding> {
    let mut found = vec![];
    let (addr, secret) = (&cfg.canary.0, &cfg.canary.1);

    // 1. collect notices at the watcher's own address
    loop {
        match door.claim(&ClaimReq { address: *addr, secret: secret.clone(), lease: Lease::new(5).unwrap() }) {
            Ok(ClaimResult::Claimed { task }) => {
                let v = serde_json::to_value(&task.data).unwrap_or_default();
                let expired = v.get("expired").and_then(|e| e.as_str()).map(str::to_owned);
                match expired {
                    // a notice: the canary's if it names it; either way it is finished so it does not wait
                    Some(id) => {
                        if st.waiting.is_some_and(|(w, _)| w.to_string() == id) {
                            st.waiting = None;
                        }
                        let _ = door.finish(&FinishReq {
                            address: *addr,
                            secret: secret.clone(),
                            id: task.id,
                            attempt: task.attempt,
                            result: Payload::new(json!({"seen": true})).unwrap(),
                            follow_ups: FollowUps::default(),
                        });
                    }
                    // the canary itself, claimed before it ended: leave it, it will expire and say so
                    None => break,
                }
            }
            Ok(ClaimResult::Empty) => break,
            Ok(ClaimResult::BadSecret) => {
                found.push(Finding::CanarySecretWrong);
                break;
            }
            Err(e) => {
                found.push(Finding::Unreachable(e));
                break;
            }
        }
    }

    // 2. the canary
    if let Some((_, since)) = st.waiting {
        if since.elapsed() > cfg.grace {
            found.push(Finding::CanaryLate { waited_secs: since.elapsed().as_secs() });
        }
    }
    if st.waiting.is_none() && !st.no_new_canary && !found.iter().any(|f| matches!(f, Finding::Unreachable(_) | Finding::CanarySecretWrong))
    {
        let t = NewTask {
            id: TaskId::random(),
            address: *addr,
            start: Start::Now,
            lifetime: Lifetime::new(1).unwrap(),
            expiry_address: *addr,
            data: Payload::new(json!({"canary": true})).unwrap(),
            receipt: Receipt::random(),
            existing: None,
        };
        match door.send(&t) {
            Ok(SendResult::Accepted { .. }) | Ok(SendResult::AlreadyAccepted { .. }) => st.waiting = Some((t.id, Instant::now())),
            Ok(other) => found.push(Finding::Unreachable(format!("the canary was not accepted: {other:?}"))),
            Err(e) => found.push(Finding::Unreachable(e)),
        }
    }

    // 3. dead letters
    if let Some(dead) = &cfg.dead_secret {
        match door.peek(&PeekReq { address: Address::DEAD_LETTER, secret: dead.clone(), limit: 5 }) {
            Ok(PeekResult::Tasks { tasks, total }) if total > 0 => {
                found.push(Finding::DeadLetters { count: total, first_ids: tasks.iter().map(|t| t.id.to_string()).collect() })
            }
            Ok(PeekResult::Tasks { .. }) => {}
            Ok(PeekResult::BadSecret) => found.push(Finding::DeadSecretWrong),
            Err(e) => found.push(Finding::Unreachable(e)),
        }
    }
    found
}

impl State {
    /// A canary has been sent and its notice has not been seen.
    pub fn canary_waiting(&self) -> bool {
        self.waiting.is_some()
    }

    /// Say each finding to the alarm: the first time it is found, and again after `repeat` while it still holds. A finding that has
    /// gone is forgotten, so its return is said at once. Returns how many were said.
    pub fn report(&mut self, found: &[Finding], cfg: &Config, alarm: &mut dyn Alarm) -> usize {
        let now = Instant::now();
        self.said.retain(|k, _| found.iter().any(|f| f.key() == *k));
        let mut said = 0;
        for f in found {
            let due = self.said.get(f.key()).is_none_or(|t| now.duration_since(*t) >= cfg.repeat);
            if due {
                alarm.say(&f.say());
                self.said.insert(f.key(), now);
                said += 1;
            }
        }
        said
    }
}
