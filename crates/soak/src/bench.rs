//! How fast, and how the table behaves. Numbers come from this machine with this Postgres; the
//! setup is printed beside them.
//!
//!     raventree-soak bench --pg "host=... user=..." [--tasks 100000] [--threads 16] [--http-services 3]
//!     raventree-soak bench --pg ... --million            (a million tasks, sent, claimed, finished)

use crate::{die, Opts};
use postgres::{Client as Pg, NoTls};
use raventree_client::Client;
use raventree_store::{full_schema, install, Store};
use raventree_types::*;
use serde_json::json;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

fn new_task(to: Address, expiry: Address) -> NewTask {
    NewTask {
        id: TaskId::random(),
        address: to,
        start: Start::Now,
        lifetime: Lifetime::new(3600).unwrap(),
        expiry_address: expiry,
        data: Payload::empty(),
        receipt: Receipt::random(),
        existing: None,
    }
}

/// Run `f(thread, i)` for i in 0..total across `threads` threads; seconds taken.
fn phase(threads: usize, total: u64, f: &(dyn Fn(usize, u64) + Sync)) -> f64 {
    let next = AtomicU64::new(0);
    let t = Instant::now();
    std::thread::scope(|s| {
        for th in 0..threads {
            let next = &next;
            s.spawn(move || loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= total {
                    break;
                }
                f(th, i);
            });
        }
    });
    t.elapsed().as_secs_f64()
}

fn fresh_db(pg: &str) -> String {
    let name = format!("rv_bench_{}", TaskId::random().uuid().simple());
    Pg::connect(&format!("{pg} dbname=postgres"), NoTls).unwrap().batch_execute(&format!("create database {name}")).unwrap();
    let params = format!("{pg} dbname={name}");
    install(&params, &full_schema()).unwrap();
    params
}

fn sizes(c: &mut Pg) -> serde_json::Value {
    let r = c
        .query_one(
            "select pg_relation_size('raventree.task'), pg_indexes_size('raventree.task'), pg_relation_size('raventree.history'), pg_indexes_size('raventree.history'),
                    (select n_live_tup from pg_stat_user_tables where relname = 'task'), (select n_dead_tup from pg_stat_user_tables where relname = 'task'),
                    (select count(*) from raventree.task), (select count(*) from raventree.history)",
            &[],
        )
        .unwrap();
    let mb = |i| r.get::<_, i64>(i) as f64 / 1_048_576.0;
    json!({"task_heap_mb": mb(0), "task_indexes_mb": mb(1), "history_heap_mb": mb(2), "history_indexes_mb": mb(3),
           "task_live_estimate": r.get::<_, i64>(4), "task_dead_estimate": r.get::<_, i64>(5), "task_rows": r.get::<_, i64>(6), "history_rows": r.get::<_, i64>(7)})
}

struct Setup {
    work: Address,
    work_secret: Secret,
    expiry: Address,
}

fn setup(params: &str) -> Setup {
    let mut s = Store::connect_allowing_weak_durability(params).unwrap();
    let (work, expiry) = (Address::random(), Address::random());
    let work_secret = Secret::random();
    s.issue(work, &work_secret).unwrap();
    s.issue(expiry, &Secret::random()).unwrap();
    Setup { work, work_secret, expiry }
}

/// send, claim, finish, each across `threads` connections straight to the store.
fn store_run(params: &str, n: u64, threads: usize) -> serde_json::Value {
    let su = setup(params);
    let stores: Vec<Mutex<Store>> = (0..threads).map(|_| Mutex::new(Store::connect_allowing_weak_durability(params).unwrap())).collect();
    let send = phase(threads, n, &|t, _| {
        let r = stores[t].lock().unwrap().send(&new_task(su.work, su.expiry)).unwrap();
        assert!(matches!(r, SendResult::Accepted { .. }));
    });
    let claimed: Mutex<Vec<(TaskId, Attempt)>> = Mutex::new(Vec::with_capacity(n as usize));
    let claim = phase(threads, n, &|t, _| {
        let req = ClaimReq { address: su.work, secret: su.work_secret.clone(), lease: Lease::new(600).unwrap() };
        match stores[t].lock().unwrap().claim(&req).unwrap() {
            ClaimResult::Claimed { task } => claimed.lock().unwrap().push((task.id, task.attempt)),
            other => panic!("expected a claim, got {other:?}"),
        }
    });
    let claimed = claimed.into_inner().unwrap();
    let finish = phase(threads, n, &|t, i| {
        let (id, attempt) = claimed[i as usize];
        let req = FinishReq {
            address: su.work,
            secret: su.work_secret.clone(),
            id,
            attempt,
            result: Payload::empty(),
            follow_ups: FollowUps::default(),
        };
        assert_eq!(stores[t].lock().unwrap().finish(&req).unwrap(), FinishResult::Finished);
    });
    json!({"tasks": n, "threads": threads, "send_per_s": n as f64 / send, "claim_per_s": n as f64 / claim, "finish_per_s": n as f64 / finish})
}

/// The same, through `k` copies of the service over HTTP.
fn http_run(params: &str, n: u64, threads: usize, k: usize) -> serde_json::Value {
    let exe = std::env::current_exe().unwrap().parent().unwrap().join("raventree-service");
    let token = Secret::random().to_hex();
    let tf = std::env::temp_dir().join(format!("{}.token", TaskId::random().uuid().simple()));
    std::fs::write(&tf, &token).unwrap();
    let mut kids: Vec<Child> = vec![];
    let mut urls = vec![];
    for _ in 0..k {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        kids.push(
            Command::new(&exe)
                .args([
                    "--listen",
                    &format!("127.0.0.1:{port}"),
                    "--db",
                    params,
                    "--admin-token-file",
                    tf.to_str().unwrap(),
                    "--threads",
                    "16",
                ])
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap_or_else(|e| die(&format!("cannot start the service: {e}"))),
        );
        urls.push(format!("127.0.0.1:{port}"));
    }
    let c = Client::new(urls, Duration::from_secs(10));
    let start = Instant::now();
    let (work, expiry) = loop {
        match (c.issue(&token, None), c.issue(&token, None)) {
            (Ok(a), Ok(b)) => break (a, b),
            _ if start.elapsed() < Duration::from_secs(20) => std::thread::sleep(Duration::from_millis(100)),
            _ => die("services did not start"),
        }
    };
    eprintln!("http: sending");
    let send = phase(threads, n, &|_, _| {
        assert!(matches!(c.send(&new_task(work.address, expiry.address)).unwrap(), SendResult::Accepted { .. }));
    });
    eprintln!("http: sent in {send:.1} s; claiming");
    let claimed: Mutex<Vec<(TaskId, Attempt)>> = Mutex::new(vec![]);
    let claim = phase(threads, n, &|_, _| {
        let req = ClaimReq { address: work.address, secret: work.secret.clone(), lease: Lease::new(600).unwrap() };
        match c.claim(&req).unwrap() {
            ClaimResult::Claimed { task } => claimed.lock().unwrap().push((task.id, task.attempt)),
            other => panic!("expected a claim, got {other:?}"),
        }
    });
    let claimed = claimed.into_inner().unwrap();
    let finish = phase(threads, n, &|_, i| {
        let (id, attempt) = claimed[i as usize];
        let req = FinishReq {
            address: work.address,
            secret: work.secret.clone(),
            id,
            attempt,
            result: Payload::empty(),
            follow_ups: FollowUps::default(),
        };
        assert_eq!(c.finish(&req).unwrap(), FinishResult::Finished);
    });
    for mut k in kids {
        let _ = k.kill();
        let _ = k.wait();
    }
    let _ = std::fs::remove_file(tf);
    json!({"tasks": n, "client_threads": threads, "services": k, "send_per_s": n as f64 / send, "claim_per_s": n as f64 / claim, "finish_per_s": n as f64 / finish})
}

/// A million tasks: sent, then claimed, then finished, in chunks, watching the rate and the table.
fn million(params: &str, threads: usize) -> serde_json::Value {
    let su = setup(params);
    let chunk = 100_000u64;
    let chunks = 10;
    let stores: Vec<Mutex<Store>> = (0..threads).map(|_| Mutex::new(Store::connect_allowing_weak_durability(params).unwrap())).collect();
    let mut sql = Pg::connect(params, NoTls).unwrap();
    let (mut sends, mut claims, mut finishes) = (vec![], vec![], vec![]);
    for _ in 0..chunks {
        let secs = phase(threads, chunk, &|t, _| {
            stores[t].lock().unwrap().send(&new_task(su.work, su.expiry)).unwrap();
        });
        sends.push((chunk as f64 / secs).round());
    }
    sql.batch_execute("analyze raventree.task").unwrap();
    let full = sizes(&mut sql);
    // One claim at a time, with a million tasks waiting: how long does a claim take?
    let mut lat = vec![];
    let req = ClaimReq { address: su.work, secret: su.work_secret.clone(), lease: Lease::new(3600).unwrap() };
    let mut held: Vec<(TaskId, Attempt)> = vec![];
    for _ in 0..2000 {
        let t = Instant::now();
        let r = stores[0].lock().unwrap().claim(&req).unwrap();
        lat.push(t.elapsed().as_micros() as u64);
        if let ClaimResult::Claimed { task } = r {
            held.push((task.id, task.attempt));
        }
    }
    lat.sort();
    let latency =
        json!({"claims_timed": lat.len(), "p50_us": lat[lat.len() / 2], "p99_us": lat[lat.len() * 99 / 100], "max_us": lat[lat.len() - 1]});
    let rest = chunk * chunks - held.len() as u64;
    let held = Mutex::new(held);
    let mut remaining = rest;
    while remaining > 0 {
        let n = remaining.min(chunk);
        let secs = phase(threads, n, &|t, _| {
            if let ClaimResult::Claimed { task } = stores[t].lock().unwrap().claim(&req).unwrap() {
                held.lock().unwrap().push((task.id, task.attempt));
            }
        });
        claims.push((n as f64 / secs).round());
        remaining -= n;
    }
    let held = held.into_inner().unwrap();
    let total = held.len() as u64;
    let mut done = 0u64;
    while done < total {
        let n = chunk.min(total - done);
        let secs = phase(threads, n, &|t, i| {
            let (id, attempt) = held[(done + i) as usize];
            let f = FinishReq {
                address: su.work,
                secret: su.work_secret.clone(),
                id,
                attempt,
                result: Payload::empty(),
                follow_ups: FollowUps::default(),
            };
            assert_eq!(stores[t].lock().unwrap().finish(&f).unwrap(), FinishResult::Finished);
        });
        finishes.push((n as f64 / secs).round());
        done += n;
    }
    std::thread::sleep(Duration::from_secs(5));
    let after = sizes(&mut sql);
    let _ = sql.batch_execute("vacuum raventree.task");
    let vacuumed = sizes(&mut sql);
    // The table is now empty and the history holds a million. How fast is a send now?
    let post = phase(threads, 20_000, &|t, _| {
        stores[t].lock().unwrap().send(&new_task(su.work, su.expiry)).unwrap();
    });
    json!({
        "tasks": chunk * chunks, "threads": threads,
        "send_per_s_by_100k": sends, "claim_per_s_by_100k": claims, "finish_per_s_by_100k": finishes,
        "claim_latency_with_a_million_waiting": latency,
        "sizes_with_a_million_waiting": full, "sizes_after_all_finished": after, "sizes_after_vacuum": vacuumed,
        "send_per_s_with_a_million_in_history": 20_000.0 / post,
    })
}

/// Send rate in three successive runs of 20,000, into whatever the database already holds.
fn probe(params: &str, threads: usize) -> serde_json::Value {
    let su = setup(params);
    let stores: Vec<Mutex<Store>> = (0..threads).map(|_| Mutex::new(Store::connect_allowing_weak_durability(params).unwrap())).collect();
    let rates: Vec<f64> = (0..3)
        .map(|_| {
            let secs = phase(threads, 20_000, &|t, _| {
                stores[t].lock().unwrap().send(&new_task(su.work, su.expiry)).unwrap();
            });
            (20_000.0 / secs).round()
        })
        .collect();
    let mut sql = Pg::connect(params, NoTls).unwrap();
    json!({"threads": threads, "send_per_s_three_runs_of_20000": rates, "sizes": sizes(&mut sql)})
}

pub fn run(o: &Opts) -> i32 {
    let pg = o.req("pg").to_string();
    let threads: usize = o.num("threads", 16);
    if let Some(db) = o.str("probe") {
        // `--probe NAME` uses the existing database NAME; `--probe new` a fresh, empty one.
        let params = if db == "new" { fresh_db(&pg) } else { format!("{pg} dbname={db}") };
        println!("{}", serde_json::to_string_pretty(&probe(&params, threads)).unwrap());
        return 0;
    }
    let params = fresh_db(&pg);
    let version: String = Pg::connect(&params, NoTls).unwrap().query_one("select version()", &[]).unwrap().get(0);
    let settings: Vec<(String, String)> = Pg::connect(&params, NoTls)
        .unwrap()
        .query("select name, setting from pg_settings where name in ('shared_buffers','synchronous_commit','fsync','max_connections','wal_level')", &[])
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    let mut out =
        json!({"postgres": version, "settings": settings, "cpus": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0)});
    if o.flag("million") {
        out["million"] = million(&params, threads);
    } else {
        let n: u64 = o.num("tasks", 100_000);
        let only = o.str("only").unwrap_or("");
        if only != "http" {
            out["store"] = store_run(&params, n, threads);
        }
        if only != "store" {
            let params2 = fresh_db(&pg);
            out["http"] = http_run(&params2, n, o.num("http-threads", 32), o.num("http-services", 3));
        }
    }
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
    0
}
