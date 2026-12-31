//! The first test, and its tools. See the README of this crate's folder in the repository root docs.
//!
//!     raventree-soak run        the soak test (10,000 tasks by default)
//!     raventree-soak collector  the process the test kills with SIGKILL (started by `run`)
//!     raventree-soak mutants    the soak test against each deliberately broken store
//!     raventree-soak bench      throughput of send, claim and finish, and table size after many tasks

mod bench;
mod collector;
mod conformance;
mod ledger;
mod mutants;
mod run;

use std::collections::HashMap;

pub struct Opts(HashMap<String, String>);

impl Opts {
    fn parse(args: Vec<String>) -> Opts {
        let mut m = HashMap::new();
        let mut it = args.into_iter().peekable();
        while let Some(a) = it.next() {
            let key = a
                .strip_prefix("--")
                .unwrap_or_else(|| die(&format!("unexpected argument {a}")))
                .to_string();
            let value = match it.peek() {
                Some(v) if !v.starts_with("--") => it.next().unwrap(),
                _ => String::new(),
            };
            m.insert(key, value);
        }
        Opts(m)
    }
    pub fn str(&self, k: &str) -> Option<&str> {
        self.0.get(k).map(|s| s.as_str())
    }
    pub fn req(&self, k: &str) -> &str {
        self.str(k).unwrap_or_else(|| die(&format!("--{k} is required")))
    }
    pub fn num<T: std::str::FromStr>(&self, k: &str, default: T) -> T {
        match self.str(k) {
            Some(v) => v.parse().unwrap_or_else(|_| die(&format!("--{k} must be a number"))),
            None => default,
        }
    }
    pub fn flag(&self, k: &str) -> bool {
        self.0.contains_key(k)
    }
    pub fn list(&self, k: &str) -> Vec<String> {
        self.str(k)
            .map(|v| v.split(',').filter(|s| !s.is_empty()).map(String::from).collect())
            .unwrap_or_default()
    }
}

pub fn die(msg: &str) -> ! {
    eprintln!("raventree-soak: {msg}");
    std::process::exit(2)
}

fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        die("usage: raventree-soak run|collector|mutants|bench [--flag value ...]");
    }
    let cmd = args.remove(0);
    let opts = Opts::parse(args);
    let code = match cmd.as_str() {
        "run" => run::run(&opts),
        "collector" => collector::run(&opts),
        "mutants" => run::mutants(&opts),
        "bench" => bench::run(&opts),
        other => die(&format!("unknown command {other}")),
    };
    std::process::exit(code);
}
