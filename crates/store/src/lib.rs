//! The only code that talks to Postgres. The six operations live in `schema.sql` as functions, so
//! one call is one transaction; this crate sends the request, reads the answer into the enum from
//! `raventree-types`, and says whether the failure was the caller's or the database's.

use postgres::types::Json;
use postgres::{Client, NoTls, Statement};
use raventree_types::*;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::fmt;

/// Step 1: the schema as first installed. Never edited once installed anywhere; later changes are numbered steps.
pub const SCHEMA: &str = include_str!("schema.sql");

/// The steps after the first, in order, each with its number. A step records itself in `raventree.schema_step`
/// and can be run twice. To change an installed database, add a step here; do not edit an earlier one.
pub const STEPS: &[(i32, &str)] = &[
    (2, include_str!("steps/0002-lease-within-life.sql")),
    (3, include_str!("steps/0003-renew-within-life.sql")),
    (4, include_str!("steps/0004-send-existing.sql")),
    (5, include_str!("steps/0005-peek.sql")),
    (6, include_str!("steps/0006-ready.sql")),
    (7, include_str!("steps/0007-recall.sql")),
    (8, include_str!("steps/0008-notices-do-not-lapse.sql")),
];

/// Step 1 and every step after it, as one text: what a new database is given. Tests that break the store
/// on purpose edit this text.
pub fn full_schema() -> String {
    let mut s = SCHEMA.to_string();
    for (_, step) in STEPS {
        s.push('\n');
        s.push_str(step);
    }
    s
}

#[derive(Debug)]
pub enum Error {
    /// The request broke a rule the database enforces (class 22 or 23). Repeating it will not help.
    Refused(String),
    /// The database could not be reached, or died mid-call. The call may or may not have happened.
    Unavailable(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Refused(m) => write!(f, "refused by the database: {m}"),
            Error::Unavailable(m) => write!(f, "database unavailable: {m}"),
        }
    }
}
impl std::error::Error for Error {}

impl From<postgres::Error> for Error {
    fn from(e: postgres::Error) -> Self {
        let text = match e.as_db_error() {
            Some(d) => format!("{} ({})", d.message(), d.code().code()),
            None => format!("{e}: {:?}", std::error::Error::source(&e)),
        };
        match e.code().map(|c| c.code()) {
            Some(c) if c.starts_with("22") || c.starts_with("23") => Error::Refused(text),
            _ => Error::Unavailable(text),
        }
    }
}

/// Install the schema into an empty database, all or nothing. Refuses a database that has one.
pub fn install(params: &str, schema: &str) -> Result<(), Error> {
    let mut c = Client::connect(params, NoTls)?;
    let present: bool = c.query_one("select to_regnamespace('raventree') is not null", &[])?.get(0);
    if present {
        return Err(Error::Refused("the raventree schema is already installed".into()));
    }
    c.batch_execute(schema)?;
    Ok(())
}

/// How long an upgrade waits for a lock before it gives up.
pub const UPGRADE_LOCK_TIMEOUT_SECS: u32 = 3;

/// Any statement of the upgrade that gives up on a lock (`step` names it, or 0 for the look at which steps are there).
fn busy_or(e: postgres::Error, step: i32) -> Error {
    if e.code().map(|c| c.code()) == Some("55P03") {
        let what = if step == 0 { "the upgrade".to_string() } else { format!("step {step}") };
        Error::Unavailable(format!(
            "{what} could not get its lock in {UPGRADE_LOCK_TIMEOUT_SECS} seconds (another transaction holds a lock it needs); nothing was changed; run the upgrade again"
        ))
    } else {
        e.into()
    }
}

/// Bring an installed database up to date: apply each step it lacks, in order, all in one transaction. Returns the
/// numbers applied (none if it is current). A database with no `schema_step` table is at step 1.
pub fn upgrade(params: &str) -> Result<Vec<i32>, Error> {
    let mut c = Client::connect(params, NoTls)?;
    let mut tx = c.transaction()?;
    // A step that needs a lock on a table waits for every open write on it to end, and every new write queues behind it.
    // Three seconds, then give up and change nothing: the caller runs it again.
    tx.batch_execute(&format!("set local lock_timeout = '{UPGRADE_LOCK_TIMEOUT_SECS}s'"))?;
    tx.execute("select pg_advisory_xact_lock(hashtext('raventree.upgrade'))", &[])?;
    let has_table: bool = tx.query_one("select to_regclass('raventree.schema_step') is not null", &[]).map_err(|e| busy_or(e, 0))?.get(0);
    if !has_table && !tx.query_one("select to_regnamespace('raventree') is not null", &[])?.get::<_, bool>(0) {
        return Err(Error::Refused("no raventree schema here: install first".into()));
    }
    // Every step the table does not list, not only those above the highest: an undo of a middle step takes its row away
    // and must be made good again. (Steps are safe to run twice, and are run in order.)
    let have: Vec<i32> = if has_table {
        tx.query("select n from raventree.schema_step", &[]).map_err(|e| busy_or(e, 0))?.iter().map(|r| r.get(0)).collect()
    } else {
        vec![1]
    };
    let mut done = vec![];
    for (n, sql) in STEPS.iter().filter(|(n, _)| !have.contains(n)) {
        tx.batch_execute(sql).map_err(|e| busy_or(e, *n))?;
        done.push(*n);
    }
    tx.commit()?;
    Ok(done)
}

/// An empty database gets the whole schema; an installed one gets the steps it lacks. Returns the steps applied
/// (`[1, 2, ...]` for a new database). Safe to run twice.
pub fn install_or_upgrade(params: &str) -> Result<Vec<i32>, Error> {
    let mut c = Client::connect(params, NoTls)?;
    let present: bool = c.query_one("select to_regnamespace('raventree') is not null", &[])?.get(0);
    drop(c);
    if present {
        return upgrade(params);
    }
    install(params, &full_schema())?;
    Ok(std::iter::once(1).chain(STEPS.iter().map(|(n, _)| *n)).collect())
}

/// One connection with the six operations prepared. Not shared between threads: give each its own.
pub struct Store {
    client: Client,
    stmts: [Statement; 7],
    has_send_existing: bool,
}

#[derive(Clone, Copy)]
enum Op {
    Send,
    Claim,
    Renew,
    Finish,
    Lookup,
    Expire,
    Issue,
}

/// Why a database's settings cannot keep the promise that an accepted task survives a crash, or `None` if they can.
/// `fsync` and `full_page_writes` are the server's; `synchronous_commit` may also be set for a database or a role.
pub fn weak_durability(fsync: &str, synchronous_commit: &str, full_page_writes: &str) -> Option<String> {
    let mut why = vec![];
    if fsync != "on" {
        why.push(format!("fsync is {fsync}"));
    }
    if synchronous_commit == "off" {
        why.push("synchronous_commit is off".to_string());
    }
    if full_page_writes != "on" {
        why.push(format!("full_page_writes is {full_page_writes}"));
    }
    if why.is_empty() {
        None
    } else {
        Some(format!(
            "this database cannot keep Raventree's first promise (an accepted task survives a crash): {}; set them on, or use `connect_allowing_weak_durability` for a benchmark",
            why.join(", ")
        ))
    }
}

fn check_durability(client: &mut Client) -> Result<(), Error> {
    let row = client
        .query_one("select current_setting('fsync'), current_setting('synchronous_commit'), current_setting('full_page_writes')", &[])?;
    match weak_durability(row.get(0), row.get(1), row.get(2)) {
        Some(why) => Err(Error::Refused(why)),
        None => Ok(()),
    }
}

impl Store {
    /// Looks again at the settings `connect` looked at. They can change under an open connection (a reload), and a
    /// store that was sound when it connected may not be now. `Refused` says why.
    pub fn check_durability(&mut self) -> Result<(), Error> {
        check_durability(&mut self.client)
    }

    /// Connects, and refuses a database whose settings lose accepted tasks in a crash (see [`weak_durability`]).
    pub fn connect(params: &str) -> Result<Store, Error> {
        Store::connect_checked(params, true)
    }

    /// For a benchmark that wants to measure without waiting for the disk. Nothing else should call it.
    pub fn connect_allowing_weak_durability(params: &str) -> Result<Store, Error> {
        Store::connect_checked(params, false)
    }

    fn connect_checked(params: &str, check: bool) -> Result<Store, Error> {
        let mut client = Client::connect(params, NoTls)?;
        if check {
            check_durability(&mut client)?;
        }
        let mut prep = |sql: &str| client.prepare(sql);
        let stmts = [
            prep("select raventree.send($1)")?,
            prep("select raventree.claim($1)")?,
            prep("select raventree.renew($1)")?,
            prep("select raventree.finish($1)")?,
            prep("select raventree.lookup($1)")?,
            prep("select raventree.expire($1)")?,
            prep("select raventree.issue($1, $2)")?,
        ];
        Ok(Store { client, stmts, has_send_existing: false })
    }

    /// False once the connection has failed; drop the store and connect again.
    pub fn is_open(&self) -> bool {
        !self.client.is_closed()
    }

    fn call<A: DeserializeOwned>(&mut self, op: Op, req: &(impl Serialize + Sync + fmt::Debug)) -> Result<A, Error> {
        let row = self.client.query_one(&self.stmts[op as usize], &[&Json(req)])?;
        let Json(answer) = row.try_get::<_, Json<A>>(0)?;
        Ok(answer)
    }

    /// For the operations added by later steps: not prepared when the connection is made, so that a service newer
    /// than its database can still send, claim and finish, and only these two fail until the step is installed.
    fn call_unprepared<A: DeserializeOwned>(&mut self, sql: &str, req: &(impl Serialize + Sync + fmt::Debug)) -> Result<A, Error> {
        let row = self.client.query_one(sql, &[&Json(req)]).map_err(|e| {
            // "no such function": the database is older than this program. That is the caller's to fix, not a failure of the
            // connection (which must not be dropped and made again for every such call), and repeating will not help.
            if e.code().map(|c| c.code()) == Some("42883") {
                Error::Refused(format!("this database lacks the schema step for {sql}; bring it up to date with `raventree-service --db ... --install-or-upgrade`"))
            } else {
                e.into()
            }
        })?;
        let Json(answer) = row.try_get::<_, Json<A>>(0)?;
        Ok(answer)
    }

    pub fn send(&mut self, r: &NewTask) -> Result<SendResult, Error> {
        // Before step 4 the store hashes the whole request, `existing` included, so a send that asked would be remembered
        // as a different request from the same send without it, and a repeat after the upgrade would not be recognised.
        // So it is not sent there.
        if r.existing.is_some() && !self.has_send_existing {
            let there: bool = self.client.query_one("select to_regprocedure('raventree._send_plain(jsonb)') is not null", &[])?.get(0);
            if !there {
                return Err(Error::Refused("this database lacks the schema step for a send that asks for what exists (step 4); bring it up to date with `raventree-service --db ... --install-or-upgrade`".into()));
            }
            self.has_send_existing = true;
        }
        self.call(Op::Send, r)
    }
    pub fn claim(&mut self, r: &ClaimReq) -> Result<ClaimResult, Error> {
        self.call(Op::Claim, r)
    }
    pub fn renew(&mut self, r: &RenewReq) -> Result<RenewResult, Error> {
        self.call(Op::Renew, r)
    }
    pub fn finish(&mut self, r: &FinishReq) -> Result<FinishResult, Error> {
        self.call(Op::Finish, r)
    }
    pub fn lookup(&mut self, r: &LookupReq) -> Result<LookupResult, Error> {
        self.call(Op::Lookup, r)
    }
    /// The live tasks at an address, without claiming any. Needs step 5.
    pub fn peek(&mut self, r: &PeekReq) -> Result<PeekResult, Error> {
        self.call_unprepared("select raventree.peek($1)", r)
    }
    /// A sender's own task read back, data and all, by its receipt. Needs step 7.
    pub fn recall(&mut self, r: &LookupReq) -> Result<RecallResult, Error> {
        self.call_unprepared("select raventree.recall($1)", r)
    }
    /// What can be claimed at an address now, and when the next one can. Needs step 6.
    pub fn ready(&mut self, r: &ReadyReq) -> Result<ReadyResult, Error> {
        self.call_unprepared("select raventree.ready($1)", r)
    }
    /// Expire up to `limit` due tasks. Safe to run from many services at once.
    pub fn expire(&mut self, limit: i32) -> Result<ExpireResult, Error> {
        let row = self.client.query_one(&self.stmts[Op::Expire as usize], &[&limit])?;
        Ok(row.try_get::<_, Json<ExpireResult>>(0)?.0)
    }
    /// Operator: make `address`, or give it a new secret.
    pub fn issue(&mut self, address: Address, secret: &Secret) -> Result<(), Error> {
        self.client.execute(&self.stmts[Op::Issue as usize], &[&address.uuid(), &secret.to_hex()])?;
        Ok(())
    }
}
