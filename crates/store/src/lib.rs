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
pub const STEPS: &[(i32, &str)] =
    &[(2, include_str!("steps/0002-lease-within-life.sql")), (3, include_str!("steps/0003-renew-within-life.sql"))];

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

/// Bring an installed database up to date: apply each step it lacks, in order, all in one transaction. Returns the
/// numbers applied (none if it is current). A database with no `schema_step` table is at step 1.
pub fn upgrade(params: &str) -> Result<Vec<i32>, Error> {
    let mut c = Client::connect(params, NoTls)?;
    let mut tx = c.transaction()?;
    tx.execute("select pg_advisory_xact_lock(hashtext('raventree.upgrade'))", &[])?;
    let has_table: bool = tx.query_one("select to_regclass('raventree.schema_step') is not null", &[])?.get(0);
    if !has_table && !tx.query_one("select to_regnamespace('raventree') is not null", &[])?.get::<_, bool>(0) {
        return Err(Error::Refused("no raventree schema here: install first".into()));
    }
    let have: i32 = if has_table { tx.query_one("select coalesce(max(n), 1) from raventree.schema_step", &[])?.get(0) } else { 1 };
    let mut done = vec![];
    for (n, sql) in STEPS.iter().filter(|(n, _)| *n > have) {
        tx.batch_execute(sql)?;
        done.push(*n);
    }
    tx.commit()?;
    Ok(done)
}

/// One connection with the six operations prepared. Not shared between threads: give each its own.
pub struct Store {
    client: Client,
    stmts: [Statement; 7],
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

impl Store {
    pub fn connect(params: &str) -> Result<Store, Error> {
        let mut client = Client::connect(params, NoTls)?;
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
        Ok(Store { client, stmts })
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

    pub fn send(&mut self, r: &NewTask) -> Result<SendResult, Error> {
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
