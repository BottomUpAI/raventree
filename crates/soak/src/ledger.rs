//! The test's own books. It records what the test sent and was told was accepted, what workers
//! were given and were told about their answers, and which notices the collector saw. It never
//! asks the store what happened; the store is only compared with it at the end.

use raventree_types::TaskId;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Same machine, same clock: allow a couple of milliseconds for the order of two reads.
const EPS: i64 = 2_000;

#[derive(Default)]
pub struct Ledger {
    /// Tasks accepted: by a definite answer to a send, or because a finish that sent them was accepted.
    pub sent: HashMap<TaskId, Sent>,
    pub claims: HashMap<TaskId, Vec<Claim>>,
    /// Accepted finishes: (attempt, answer was `Finished`, time the answer arrived).
    pub finishes: HashMap<TaskId, Vec<(u32, bool, i64)>>,
    pub answers: Vec<Answer>,
    pub counts: BTreeMap<&'static str, u64>,
    pub violations: Vec<String>,
}

pub struct Sent {
    /// The earliest the task could have started, as far as the sender can tell on its own.
    pub not_before: i64,
    /// When it is due to expire, if the sender was told.
    pub expires_at: Option<i64>,
}

pub struct Claim {
    pub attempt: u32,
    pub asked: i64,
    pub got: i64,
    pub not_before: i64,
    pub lease_end: i64,
    /// A renewal whose answer was lost: the real lease end is unknown.
    pub uncertain: bool,
}

pub struct Answer {
    pub id: TaskId,
    pub attempt: u32,
    pub what: &'static str,
    pub asked: i64,
    pub accepted: bool,
}

impl Ledger {
    pub fn count(&mut self, what: &'static str) {
        *self.counts.entry(what).or_default() += 1;
    }
    pub fn violation(&mut self, text: String) {
        if self.violations.len() < 200 {
            self.violations.push(text);
        }
    }
    pub fn sent(&mut self, id: TaskId, s: Sent) {
        self.sent.entry(id).or_insert(s);
    }
    pub fn claimed(&mut self, id: TaskId, c: Claim) {
        self.claims.entry(id).or_default().push(c);
    }
    fn claim_mut(&mut self, id: TaskId, attempt: u32) -> Option<&mut Claim> {
        self.claims.get_mut(&id)?.iter_mut().find(|c| c.attempt == attempt)
    }
    pub fn renewed(&mut self, id: TaskId, attempt: u32, until: i64) {
        if let Some(c) = self.claim_mut(id, attempt) {
            c.lease_end = c.lease_end.max(until);
        }
    }
    pub fn lease_uncertain(&mut self, id: TaskId, attempt: u32) {
        if let Some(c) = self.claim_mut(id, attempt) {
            c.uncertain = true;
        }
    }
    pub fn answered(&mut self, id: TaskId, attempt: u32, what: &'static str, asked: i64, accepted: bool) {
        self.answers.push(Answer {
            id,
            attempt,
            what,
            asked,
            accepted,
        });
    }
    pub fn finished(&mut self, id: TaskId, attempt: u32, first: bool, got: i64) {
        self.finishes.entry(id).or_default().push((attempt, first, got));
    }

    /// Every rule the first test promises, checked against the books and the notices the collector
    /// wrote down (expired task -> the notice ids seen for it, with the time each arrived).
    pub fn verify(&self, notices: &HashMap<TaskId, Vec<(TaskId, i64)>>) -> Vec<String> {
        let mut bad = self.violations.clone();
        let mut say = |s: String| {
            if bad.len() < 400 {
                bad.push(s)
            }
        };
        let (mut finished, mut expired) = (0u64, 0u64);
        for (id, s) in &self.sent {
            let fin = self.finishes.get(id);
            let exp = notices.get(id);
            match (fin, exp) {
                (Some(_), Some(_)) => say(format!("{id}: ended twice, finished and expired")),
                (None, None) => say(format!("{id}: lost, neither finished nor expired")),
                _ => {}
            }
            if let Some(f) = fin {
                finished += 1;
                let attempts: BTreeSet<u32> = f.iter().map(|x| x.0).collect();
                if attempts.len() > 1 {
                    say(format!("{id}: finished by attempts {attempts:?}, ended twice"));
                }
                if f.iter().filter(|x| x.1).count() > 1 {
                    say(format!("{id}: `finished` was answered more than once"));
                }
            }
            if let Some(n) = exp {
                expired += 1;
                let distinct: BTreeSet<_> = n.iter().map(|x| x.0).collect();
                if distinct.len() != 1 {
                    say(format!("{id}: {} different notices", distinct.len()));
                }
                if let Some(e) = s.expires_at {
                    if n.iter().any(|x| x.1 < e - EPS) {
                        say(format!("{id}: a notice arrived before the task was due to expire"));
                    }
                }
            }
            let claims = self.claims.get(id).map(|v| v.as_slice()).unwrap_or(&[]);
            for c in claims {
                if c.got < s.not_before - EPS || c.got < c.not_before - EPS {
                    say(format!(
                        "{id}: handed out {} ms before its start",
                        (s.not_before.max(c.not_before) - c.got) / 1000
                    ));
                }
                if let Some(f) = fin {
                    if f.iter().any(|x| c.asked > x.2 + EPS) {
                        say(format!("{id}: handed out again after its finish was accepted"));
                    }
                }
            }
            let mut by_attempt: Vec<&Claim> = claims.iter().collect();
            by_attempt.sort_by_key(|c| c.attempt);
            for w in by_attempt.windows(2) {
                if w[1].got < w[0].lease_end - EPS {
                    say(format!(
                        "{id}: attempt {} was handed out {} ms before attempt {}'s lease ended",
                        w[1].attempt,
                        (w[0].lease_end - w[1].got) / 1000,
                        w[0].attempt
                    ));
                }
            }
        }
        for a in self.answers.iter().filter(|a| a.accepted) {
            let Some(s) = self.sent.get(&a.id) else { continue };
            if let Some(e) = s.expires_at {
                if a.asked > e + EPS {
                    say(format!("{}: a {} asked after the expiry time was accepted", a.id, a.what));
                }
            }
            if let Some(c) = self.claims.get(&a.id).and_then(|v| v.iter().find(|c| c.attempt == a.attempt)) {
                if !c.uncertain && a.asked > c.lease_end + EPS {
                    say(format!(
                        "{}: a {} asked {} ms after its lease ended was accepted",
                        a.id,
                        a.what,
                        (a.asked - c.lease_end) / 1000
                    ));
                }
            }
        }
        for id in notices.keys() {
            if !self.sent.contains_key(id) {
                say(format!("{id}: a notice for a task nobody sent"));
            }
        }
        for id in self.finishes.keys() {
            if !self.sent.contains_key(id) {
                say(format!("{id}: finished, but never sent"));
            }
        }
        let sent = self.sent.len() as u64;
        if sent != finished + expired {
            say(format!(
                "sent {sent} but finished {finished} + expired {expired} = {}",
                finished + expired
            ));
        }
        bad
    }
}
