//! raventree-watch: see the library's documentation. Exit code 0 is "nothing wrong" with `--once`, 1 is "something was found".

use raventree_client::Client;
use raventree_types::*;
use raventree_watch::*;
use std::io::Write;
use std::process::Command;
use std::time::Duration;

const USAGE: &str = "raventree-watch: says when Raventree's expiry stops working or a dead letter is left unread.

  raventree-watch --service HOST:PORT --make-canary FILE --admin-token-file FILE
      once: make the watcher's own address and write it (address and secret) to FILE, readable by its owner alone
  raventree-watch --service HOST:PORT --canary FILE [--dead-secret-file FILE] [--alarm-cmd PROGRAM]
                  [--every SECONDS] [--once] [--grace SECONDS] [--repeat-minutes N]
      look every SECONDS (60). PROGRAM is run with the message as its one argument (no shell) each time something
      is found, and again every --repeat-minutes (60) while it holds. --once looks once and exits 1 if anything was found.
      The dead-letter address has no secret until an operator issues one (raventree-service --db ... --issue --address
      00000000-0000-0000-0000-00000000dead); give it with --dead-secret-file to have dead letters looked at.
  --service may be given more than once.";

fn die(m: &str) -> ! {
    eprintln!("raventree-watch: {m}");
    std::process::exit(2)
}

struct Run(Option<String>);
impl Alarm for Run {
    fn say(&mut self, message: &str) {
        eprintln!("{message}");
        if let Some(p) = &self.0 {
            match Command::new(p).arg(message).status() {
                Ok(s) if s.success() => {}
                Ok(s) => eprintln!("raventree-watch: the alarm command exited {s}"),
                Err(e) => eprintln!("raventree-watch: the alarm command did not start: {e}"),
            }
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") || args.is_empty() {
        println!("{USAGE}");
        return;
    }
    let mut flags: Vec<(String, Option<String>)> = vec![];
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        match a.as_str() {
            "--once" => flags.push((a.clone(), None)),
            "--service" | "--canary" | "--make-canary" | "--admin-token-file" | "--dead-secret-file" | "--alarm-cmd" | "--every"
            | "--grace" | "--repeat-minutes" => {
                i += 1;
                flags.push((a.clone(), Some(args.get(i).cloned().unwrap_or_else(|| die(&format!("{a} needs a value"))))));
            }
            other => die(&format!("unknown flag {other}\n\n{USAGE}")),
        }
        i += 1;
    }
    let all = |n: &str| flags.iter().filter(|(k, _)| k == n).filter_map(|(_, v)| v.clone()).collect::<Vec<_>>();
    let one = |n: &str| all(n).pop();
    let num = |n: &str, d: u64| {
        one(n).map(|v| v.parse().unwrap_or_else(|_| die(&format!("{n} is a number of seconds (or minutes)")))).unwrap_or(d)
    };
    let services = all("--service");
    if services.is_empty() {
        die("--service HOST:PORT is needed");
    }
    let client = Client::new(services, Duration::from_secs(10));

    if let Some(file) = one("--make-canary") {
        let tok = one("--admin-token-file").unwrap_or_else(|| die("--make-canary needs --admin-token-file"));
        let token = std::fs::read_to_string(&tok).unwrap_or_else(|e| die(&format!("{tok}: {e}")));
        let issued = client.issue(token.trim(), None).unwrap_or_else(|e| die(&e.to_string()));
        write_private(&file, &serde_json::to_string(&issued).unwrap());
        println!("wrote {file}");
        return;
    }

    let canary_file = one("--canary").unwrap_or_else(|| die("--canary FILE is needed (make it with --make-canary)"));
    let issued: Issued =
        serde_json::from_str(&std::fs::read_to_string(&canary_file).unwrap_or_else(|e| die(&format!("{canary_file}: {e}"))))
            .unwrap_or_else(|e| die(&format!("{canary_file}: {e}")));
    let dead = one("--dead-secret-file").map(|f| {
        let s = std::fs::read_to_string(&f).unwrap_or_else(|e| die(&format!("{f}: {e}")));
        // the file may be the JSON `--issue` printed, or the bare hex
        let hex = serde_json::from_str::<Issued>(&s).map(|i| i.secret.to_hex()).unwrap_or_else(|_| s.trim().to_string());
        Secret::from_hex(&hex).unwrap_or_else(|_| die(&format!("{f}: not a secret")))
    });
    if dead.is_none() {
        eprintln!("raventree-watch: no --dead-secret-file: dead letters will not be looked at");
    }
    let mut cfg = Config::new((issued.address, issued.secret), dead);
    cfg.grace = Duration::from_secs(num("--grace", 30));
    cfg.repeat = Duration::from_secs(60 * num("--repeat-minutes", 60));
    let every = Duration::from_secs(num("--every", 60));
    let once = flags.iter().any(|(k, _)| k == "--once");
    let mut door = client;
    let mut st = State::default();
    let mut alarm = Run(one("--alarm-cmd"));
    loop {
        let found = tick(&mut door, &cfg, &mut st);
        st.report(&found, &cfg, &mut alarm);
        if once {
            // one look cannot see a canary's notice (it is sent now and comes back in a second): wait for it, once
            if found.is_empty() {
                std::thread::sleep(Duration::from_secs(5));
                st.no_new_canary = true;
                let mut again = tick(&mut door, &cfg, &mut st);
                if st.canary_waiting() && !again.iter().any(|f| f.key() == "canary-late") {
                    again.push(Finding::CanaryLate { waited_secs: 5 });
                }
                st.report(&again, &cfg, &mut alarm);
                std::process::exit(if again.is_empty() { 0 } else { 1 });
            }
            std::process::exit(1);
        }
        std::thread::sleep(every);
    }
}

fn write_private(path: &str, text: &str) {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f =
        std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(path).unwrap_or_else(|e| die(&format!("{path}: {e}")));
    f.write_all(text.as_bytes()).unwrap_or_else(|e| die(&format!("{path}: {e}")));
}
