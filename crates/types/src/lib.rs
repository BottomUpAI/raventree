//! The vocabulary of Raventree: tasks, addresses, times, outcomes and errors.
//!
//! Every type that has a rule checks it in the only constructor it has, and `Deserialize` goes
//! through that constructor, so a value of the type is a value that passed. The store checks the
//! same rules again in Postgres; this crate is the first of the two locks, not the only one.
//!
//! Wire shape: everything is JSON. Times are whole microseconds since the Unix epoch. Secrets are
//! 64 hex digits. Each operation's answer is an enum tagged by `"result"`.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::fmt;
use std::io::Read;
use uuid::Uuid;

/// Why a value was refused by its constructor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Invalid {
    OutOfRange {
        what: &'static str,
        min: u64,
        max: u64,
    },
    PayloadTooLarge {
        bytes: usize,
    },
    /// Deeper than [`MAX_JSON_DEPTH`], or a number that would not survive the trip unchanged.
    PayloadShape(&'static str),
    TimestampOutOfRange,
    TooManyFollowUps {
        count: usize,
    },
    /// A follow-up asked for `existing`; follow-ups are sent as plain sends.
    FollowUpExisting,
    Hex,
}

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Invalid::OutOfRange { what, min, max } => {
                write!(f, "{what} must be between {min} and {max}")
            }
            Invalid::PayloadTooLarge { bytes } => {
                write!(f, "JSON is {bytes} bytes; the limit is {MAX_PAYLOAD_BYTES}")
            }
            Invalid::PayloadShape(why) => write!(f, "JSON not accepted: {why}"),
            Invalid::TimestampOutOfRange => write!(f, "a time must lie between 1970 and 2128"),
            Invalid::TooManyFollowUps { count } => {
                write!(f, "{count} follow-ups; the limit is {MAX_FOLLOW_UPS}")
            }
            Invalid::Hex => write!(f, "a secret is exactly 64 hex digits"),
            Invalid::FollowUpExisting => write!(f, "a follow-up is sent as a plain send: it may not ask for `existing`"),
        }
    }
}
impl std::error::Error for Invalid {}

pub const MAX_PAYLOAD_BYTES: usize = 64 * 1024;
pub const MAX_LIFETIME_SECS: u32 = 3600;
pub const MAX_LEASE_SECS: u32 = 3600;
pub const MAX_DELAY_SECS: u64 = 100 * 365 * 24 * 3600;
pub const MAX_FOLLOW_UPS: usize = 16;
/// The latest moment a timestamp may name (about the year 2128): a hundred years and a bit.
pub const MAX_TIMESTAMP_MICROS: i64 = 5_000_000_000_000_000;
/// How deeply JSON may nest. The service's answers wrap a payload in up to three more levels, and
/// the JSON reader gives up at 128.
pub const MAX_JSON_DEPTH: usize = 100;

/// Fill `N` bytes from the operating system. Failing to get entropy is not recoverable.
pub fn random_bytes<const N: usize>() -> [u8; N] {
    let mut b = [0u8; N];
    std::fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut b)).expect("cannot read /dev/urandom");
    b
}

// ---- ids -------------------------------------------------------------------------------------

macro_rules! uuid_type {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(Uuid);
        impl $name {
            pub fn random() -> Self {
                $name(uuid::Builder::from_random_bytes(random_bytes()).into_uuid())
            }
            pub fn from_uuid(u: Uuid) -> Self {
                $name(u)
            }
            pub fn uuid(&self) -> Uuid {
                self.0
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}
uuid_type!(TaskId, "A task's id. The sender picks it; it is also the idempotency key for the send and for anything the worker does.");
uuid_type!(Address, "Where tasks are collected. Knowing it lets you send; collecting needs its secret.");

impl Address {
    /// Where the notice of an expired notice goes. The schema creates it; an operator issues its secret.
    pub const DEAD_LETTER: Address = Address(Uuid::from_u128(0xdead));
}

macro_rules! secret_type {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Clone)]
        pub struct $name([u8; 32]);
        impl $name {
            pub fn random() -> Self {
                $name(random_bytes())
            }
            pub fn from_hex(s: &str) -> Result<Self, Invalid> {
                let b = s.as_bytes();
                if b.len() != 64 {
                    return Err(Invalid::Hex);
                }
                let mut out = [0u8; 32];
                for (i, pair) in b.chunks(2).enumerate() {
                    let hi = (pair[0] as char).to_digit(16).ok_or(Invalid::Hex)?;
                    let lo = (pair[1] as char).to_digit(16).ok_or(Invalid::Hex)?;
                    out[i] = (hi * 16 + lo) as u8;
                }
                Ok($name(out))
            }
            /// The one way to see the secret. Do not log it.
            pub fn to_hex(&self) -> String {
                self.0.iter().map(|b| format!("{b:02x}")).collect()
            }
        }
        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "(hidden)"))
            }
        }
        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(&self.to_hex())
            }
        }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let s = String::deserialize(d)?;
                $name::from_hex(&s).map_err(serde::de::Error::custom)
            }
        }
    };
}
secret_type!(Secret, "Lets the holder of an address claim from it. The store keeps only its hash.");
secret_type!(Receipt, "Chosen by the sender of a task; lets only the sender look the task up. The store keeps only its hash.");

// ---- numbers with limits -----------------------------------------------------------------------

macro_rules! bounded {
    ($name:ident, $int:ty, $min:expr, $max:expr, $what:literal, $doc:literal) => {
        #[doc = $doc]
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Hash, Serialize)]
        #[serde(transparent)]
        pub struct $name($int);
        impl $name {
            pub fn new(n: $int) -> Result<Self, Invalid> {
                if ($min..=$max).contains(&n) {
                    Ok($name(n))
                } else {
                    Err(Invalid::OutOfRange { what: $what, min: $min as u64, max: $max as u64 })
                }
            }
            pub fn get(&self) -> $int {
                self.0
            }
        }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                $name::new(<$int>::deserialize(d)?).map_err(serde::de::Error::custom)
            }
        }
    };
}
bounded!(Lifetime, u32, 1, MAX_LIFETIME_SECS, "lifetime in seconds", "How long a task may live after its start: 1 second to 1 hour.");
bounded!(Lease, u32, 1, MAX_LEASE_SECS, "lease in seconds", "How long a claim lasts unless renewed: 1 second to 1 hour.");
bounded!(Delay, u64, 0, MAX_DELAY_SECS, "delay in seconds", "How long to wait before a task starts: up to a hundred years.");
bounded!(Attempt, u32, 1, u32::MAX, "attempt", "Which claim of a task this is, counting from 1.");

/// A moment, in whole microseconds since the Unix epoch, by the store's clock.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Hash, Serialize)]
#[serde(transparent)]
pub struct Timestamp(i64);

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Timestamp::from_micros(i64::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

impl Timestamp {
    pub fn from_micros(us: i64) -> Result<Self, Invalid> {
        if (0..=MAX_TIMESTAMP_MICROS).contains(&us) {
            Ok(Timestamp(us))
        } else {
            Err(Invalid::TimestampOutOfRange)
        }
    }
    pub fn micros(&self) -> i64 {
        self.0
    }
    /// The local clock. Only for tests and tools on the store's machine; the store uses its own.
    pub fn local_now() -> Self {
        let d = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).expect("clock before 1970");
        Timestamp(d.as_micros() as i64)
    }
}

/// When a task ends by itself. Dead letters never do.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Expires {
    At(Timestamp),
    Never,
}

/// JSON of at most 64 KB that comes out of the store as it went in: nested at most
/// [`MAX_JSON_DEPTH`] deep, and every number either a whole number that fits in 64 bits or a decimal
/// between 1e-6 and 1e15 in size (a larger number would be rounded, or written out in full by
/// Postgres and so swell past the limit; put such numbers in strings).
#[derive(Clone, PartialEq, Debug, Serialize)]
#[serde(transparent)]
pub struct Payload(Value);

impl Payload {
    pub fn new(v: Value) -> Result<Self, Invalid> {
        check_shape(&v)?;
        let bytes = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(usize::MAX);
        if bytes > MAX_PAYLOAD_BYTES {
            return Err(Invalid::PayloadTooLarge { bytes });
        }
        Ok(Payload(v))
    }
    pub fn empty() -> Self {
        Payload(Value::Object(Default::default()))
    }
    pub fn json(&self) -> &Value {
        &self.0
    }
}
fn check_shape(v: &Value) -> Result<(), Invalid> {
    // An explicit stack: a hostile value may be deeper than the real stack allows.
    let mut stack = vec![(v, 1usize)];
    while let Some((v, depth)) = stack.pop() {
        if depth > MAX_JSON_DEPTH {
            return Err(Invalid::PayloadShape("nested too deeply"));
        }
        match v {
            Value::Array(a) => stack.extend(a.iter().map(|x| (x, depth + 1))),
            Value::Object(o) => stack.extend(o.values().map(|x| (x, depth + 1))),
            Value::Number(n) if n.is_f64() => {
                let x = n.as_f64().unwrap_or(f64::NAN).abs();
                if x != 0.0 && !(1e-6..1e15).contains(&x) {
                    return Err(Invalid::PayloadShape("a number outside 1e-6..1e15 that is not a 64-bit integer; use a string"));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

impl<'de> Deserialize<'de> for Payload {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Payload::new(Value::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

// ---- sending -----------------------------------------------------------------------------------

/// When a task may first be claimed.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Start {
    Now,
    In(Delay),
    At(Timestamp),
}

/// Follow-up tasks sent by one Finish: at most [`MAX_FOLLOW_UPS`].
#[derive(Clone, Debug, Default, Serialize)]
#[serde(transparent)]
pub struct FollowUps(Vec<NewTask>);

impl FollowUps {
    pub fn new(v: Vec<NewTask>) -> Result<Self, Invalid> {
        if v.iter().any(|t| t.existing.is_some()) {
            return Err(Invalid::FollowUpExisting);
        }
        if v.len() > MAX_FOLLOW_UPS {
            return Err(Invalid::TooManyFollowUps { count: v.len() });
        }
        Ok(FollowUps(v))
    }
    pub fn tasks(&self) -> &[NewTask] {
        &self.0
    }
}
impl<'de> Deserialize<'de> for FollowUps {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        FollowUps::new(Vec::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

/// A task as its sender writes it. The store turns `start` and `lifetime` into `not_before` and
/// `expires_at` on its own clock. Sending the same value again is answered the same way, so a
/// sender who lost the answer repeats the send unchanged.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NewTask {
    pub id: TaskId,
    pub address: Address,
    pub start: Start,
    pub lifetime: Lifetime,
    pub expiry_address: Address,
    pub data: Payload,
    pub receipt: Receipt,
    /// What to do if the id is already in use by a different request: leave out (refuse, `IdTaken`) or ask
    /// for the task that exists (`SendResult::Exists`). Left out of the wire form when absent, so a task sent
    /// without it is the same bytes as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing: Option<Existing>,
}

/// See [`NewTask::existing`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Existing {
    Return,
}

/// Where a task is, as far as a stranger who knows its id may be told: no data, no result.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    Scheduled,
    Waiting,
    Claimed,
    Finished,
    Expired,
}

/// What a worker sees of a claimed task: everything but `expiry_address`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerTask {
    pub id: TaskId,
    pub address: Address,
    pub not_before: Timestamp,
    pub expires_at: Expires,
    pub data: Payload,
    pub attempt: Attempt,
    pub leased_until: Timestamp,
}

/// The data of an expiry notice.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Notice {
    pub expired: TaskId,
    pub address: Address,
    pub attempts: u32,
}

// ---- requests ----------------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClaimReq {
    pub address: Address,
    pub secret: Secret,
    pub lease: Lease,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RenewReq {
    pub address: Address,
    pub secret: Secret,
    pub id: TaskId,
    pub attempt: Attempt,
    pub lease: Lease,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FinishReq {
    pub address: Address,
    pub secret: Secret,
    pub id: TaskId,
    pub attempt: Attempt,
    pub result: Payload,
    pub follow_ups: FollowUps,
}

/// Look at the live tasks of an address without claiming any. Needs the address's secret.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PeekReq {
    pub address: Address,
    pub secret: Secret,
    /// At most this many, oldest start first; the store caps it at 200.
    pub limit: u32,
}

/// Ask when an address will have something to claim. Needs the address's secret.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReadyReq {
    pub address: Address,
    pub secret: Secret,
}

/// As `ReadyReq`, and the service holds the answer back until something is claimable or `seconds` (1 to 30) pass.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WaitReq {
    pub address: Address,
    pub secret: Secret,
    pub seconds: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LookupReq {
    pub id: TaskId,
    pub receipt: Receipt,
}

/// Operator request: make an address, or give an existing one a new secret.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct IssueReq {
    pub address: Option<Address>,
}

// ---- answers -----------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendRefusal {
    /// Nobody was given this address (or it is the dead-letter address, which only the store sends to).
    UnknownAddress,
    UnknownExpiryAddress,
    /// The id is in use by a different task.
    IdTaken,
    /// The task would already be over.
    AlreadyExpired,
    /// The start is more than a hundred years away.
    StartTooFar,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum SendResult {
    Accepted {
        not_before: Timestamp,
        expires_at: Timestamp,
    },
    /// The same task was accepted before; nothing changed.
    AlreadyAccepted {
        not_before: Timestamp,
        expires_at: Timestamp,
    },
    /// The id is in use by a different request, and this send asked to be told where that task is (`existing`).
    /// `yours`: the sender holds its receipt, so `lookup` will tell it more. Nothing was changed.
    Exists {
        state: TaskState,
        yours: bool,
        not_before: Timestamp,
        expires_at: Timestamp,
    },
    Refused {
        reason: SendRefusal,
    },
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum ClaimResult {
    Claimed { task: WorkerTask },
    Empty,
    BadSecret,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum RenewResult {
    Renewed {
        leased_until: Timestamp,
    },
    /// The lease has ended, another attempt holds the task, or the task is over.
    Late,
    BadSecret,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum FinishResult {
    Finished,
    /// This attempt already finished it; nothing changed.
    AlreadyFinished,
    Late,
    BadSecret,
    FollowUpRefused {
        index: u32,
        reason: SendRefusal,
    },
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum ExpireResult {
    Expired { count: u32 },
}

/// A live task as `peek` shows it: what a worker would be shown, without a claim having been made.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PeekTask {
    pub id: TaskId,
    pub address: Address,
    pub kind: String,
    pub state: TaskState,
    pub not_before: Timestamp,
    pub expires_at: Expires,
    pub data: Payload,
    /// How many claims it has had.
    pub attempt: u32,
    pub leased_until: Option<Timestamp>,
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum PeekResult {
    /// `total` is how many live tasks the address has; `tasks` may be fewer (the limit).
    Tasks {
        tasks: Vec<PeekTask>,
        total: u64,
    },
    BadSecret,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum ReadyResult {
    /// `ready` tasks can be claimed now; the next becomes claimable at `next_at`, `next_in` microseconds from the store's now (none: nothing is coming).
    Ready {
        ready: u64,
        next_at: Option<Timestamp>,
        next_in: Option<u64>,
    },
    BadSecret,
}

/// A task read back by the one who sent it (`recall`, asked with a `LookupReq`).
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum RecallResult {
    /// No such task, or not yours.
    NotFound,
    Recalled {
        state: TaskState,
        data: Payload,
        attempts: u32,
        /// What a finished task was finished with.
        #[serde(default)]
        finished_with: Option<Payload>,
        /// The task an expired task's notice became.
        #[serde(default)]
        notice: Option<TaskId>,
    },
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum LookupResult {
    /// No such task, or not yours.
    NotFound,
    Scheduled {
        not_before: Timestamp,
    },
    Waiting,
    Claimed {
        attempt: Attempt,
        leased_until: Timestamp,
    },
    Finished {
        result: Payload,
    },
    Expired {
        notice: TaskId,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Issued {
    pub address: Address,
    pub secret: Secret,
}

/// The body of every non-answer from the service.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ErrorBody {
    pub error: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn limits_hold_on_construction_and_on_the_wire() {
        assert!(Lifetime::new(0).is_err());
        assert!(Lifetime::new(3601).is_err());
        assert_eq!(Lifetime::new(3600).unwrap().get(), 3600);
        assert!(serde_json::from_value::<Lifetime>(json!(7200)).is_err());
        assert!(Lease::new(0).is_err());
        assert!(Delay::new(MAX_DELAY_SECS + 1).is_err());
        assert!(Attempt::new(0).is_err());
        let big = Value::String("x".repeat(MAX_PAYLOAD_BYTES));
        assert!(matches!(Payload::new(big.clone()), Err(Invalid::PayloadTooLarge { .. })));
        assert!(serde_json::from_value::<Payload>(big).is_err());
        assert!(Payload::new(json!({"a": "x".repeat(1000)})).is_ok());
        assert!(Timestamp::from_micros(-1).is_err() && Timestamp::from_micros(MAX_TIMESTAMP_MICROS + 1).is_err());
        assert!(serde_json::from_value::<Timestamp>(json!(i64::MAX)).is_err());
        let many: Vec<NewTask> = (0..=MAX_FOLLOW_UPS).map(|_| sample()).collect();
        assert!(FollowUps::new(many).is_err());
    }

    #[test]
    fn json_that_would_not_come_back_unchanged_is_refused() {
        let nested = |n: usize| serde_json::from_str::<Value>(&format!("{}{}", "[".repeat(n), "]".repeat(n))).unwrap();
        assert!(Payload::new(nested(MAX_JSON_DEPTH)).is_ok());
        assert!(matches!(Payload::new(nested(MAX_JSON_DEPTH + 1)), Err(Invalid::PayloadShape(_))));
        // A Value built by hand can be deeper than the JSON reader would ever read.
        let mut deep = Value::Null;
        for _ in 0..3000 {
            deep = Value::Array(vec![deep]);
        }
        assert!(Payload::new(deep).is_err());
        for ok in ["0", "42", "-7", "18446744073709551615", "1.5", "0.000001", "999999999999999.0", "0.0"] {
            assert!(Payload::new(serde_json::from_str(ok).unwrap()).is_ok(), "{ok}");
        }
        for bad in ["1e300", "1e-300", "12345678901234567890123", "0.0000001", "1e15", "-1e20"] {
            assert!(Payload::new(serde_json::from_str(bad).unwrap()).is_err(), "{bad}");
        }
    }

    fn sample() -> NewTask {
        NewTask {
            id: TaskId::random(),
            address: Address::random(),
            start: Start::In(Delay::new(5).unwrap()),
            lifetime: Lifetime::new(60).unwrap(),
            expiry_address: Address::random(),
            data: Payload::empty(),
            receipt: Receipt::random(),
            existing: None,
        }
    }

    #[test]
    fn secrets_round_trip_and_never_print() {
        let s = Secret::random();
        let hex = s.to_hex();
        assert_eq!(hex.len(), 64);
        assert_eq!(Secret::from_hex(&hex).unwrap().to_hex(), hex);
        assert!(Secret::from_hex(&hex[1..]).is_err());
        assert!(Secret::from_hex(&"zz".repeat(32)).is_err());
        assert!(!format!("{s:?} {:?}", sample()).contains(&hex));
        assert_ne!(Secret::random().to_hex(), hex);
    }

    #[test]
    fn a_task_survives_json() {
        let t = sample();
        let back: NewTask = serde_json::from_str(&serde_json::to_string(&t).unwrap()).unwrap();
        assert_eq!(back.id, t.id);
        assert_eq!(back.start, t.start);
        assert_eq!(back.receipt.to_hex(), t.receipt.to_hex());
    }

    #[test]
    fn answers_have_a_stable_shape() {
        assert_eq!(serde_json::to_value(ClaimResult::Empty).unwrap(), json!({"result": "empty"}));
        assert_eq!(serde_json::to_value(Expires::Never).unwrap(), json!("never"));
        assert_eq!(serde_json::to_value(Expires::At(Timestamp::from_micros(5).unwrap())).unwrap(), json!({"at": 5}));
        assert_eq!(serde_json::to_value(Start::Now).unwrap(), json!("now"));
        assert_eq!(serde_json::to_value(Start::In(Delay::new(3).unwrap())).unwrap(), json!({"in": 3}));
        let r: FinishResult =
            serde_json::from_value(json!({"result": "follow_up_refused", "index": 2, "reason": "unknown_address"})).unwrap();
        assert_eq!(r, FinishResult::FollowUpRefused { index: 2, reason: SendRefusal::UnknownAddress });
        // An answer this crate does not know is an error, not a guess.
        assert!(serde_json::from_value::<FinishResult>(json!({"result": "maybe"})).is_err());
    }

    #[test]
    fn the_dead_letter_address_is_fixed() {
        assert_eq!(Address::DEAD_LETTER.to_string(), "00000000-0000-0000-0000-00000000dead");
    }
}
