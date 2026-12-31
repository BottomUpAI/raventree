//! Rules the Rust types would stop anyway, asked of the database directly with raw JSON, so that
//! the database is shown to refuse them too. Returns what went wrong.

use postgres::Client;
use raventree_types::*;
use serde_json::{json, Value};

fn call(c: &mut Client, f: &str, req: Value) -> Result<Value, String> {
    let row = c
        .query_one(&format!("select raventree.{f}($1::text::jsonb)::text"), &[&req.to_string()])
        .map_err(|e| format!("{:?}", e.as_db_error().map(|d| d.message().to_string()).unwrap_or(e.to_string())))?;
    Ok(serde_json::from_str(&row.get::<_, String>(0)).unwrap())
}

pub fn check(c: &mut Client) -> Vec<String> {
    let mut bad = vec![];
    let (a, k) = (Address::random(), Secret::random());
    c.execute("select raventree.issue($1, $2)", &[&a.uuid(), &k.to_hex()]).unwrap();
    let task = |lifetime: Value, start: Value, to: Address, data: Value| json!({"id": TaskId::random(), "address": to, "start": start, "lifetime": lifetime, "expiry_address": a, "data": data, "receipt": Receipt::random()});
    let mut expect = |what: &str, got: Result<Value, String>, ok: &dyn Fn(&Result<Value, String>) -> bool| {
        if !ok(&got) {
            bad.push(format!("conformance: {what}: got {got:?}"));
        }
    };
    let refused =
        |reason: &'static str| move |r: &Result<Value, String>| matches!(r, Ok(v) if v["result"] == "refused" && v["reason"] == reason);
    let errored = |r: &Result<Value, String>| r.is_err();
    expect(
        "a task good for 61 minutes",
        call(c, "send", task(json!(3660), json!("now"), a, json!({}))),
        &errored,
    );
    expect(
        "a task good for 0 seconds",
        call(c, "send", task(json!(0), json!("now"), a, json!({}))),
        &refused("already_expired"),
    );
    expect(
        "an address nobody made",
        call(c, "send", task(json!(60), json!("now"), Address::random(), json!({}))),
        &refused("unknown_address"),
    );
    expect(
        "a start so far back it is already over",
        call(c, "send", task(json!(60), json!({"at": 1_000_000}), a, json!({}))),
        &refused("already_expired"),
    );
    expect(
        "200 KB of data",
        call(c, "send", task(json!(60), json!("now"), a, json!({"x": "y".repeat(200_000)}))),
        &errored,
    );
    let ok = task(json!(60), json!({"in": 3_000_000_000u64}), a, json!({}));
    expect(
        "a start decades ahead",
        call(c, "send", ok.clone()),
        &|r| matches!(r, Ok(v) if v["result"] == "accepted"),
    );
    expect(
        "the same task again",
        call(c, "send", ok.clone()),
        &|r| matches!(r, Ok(v) if v["result"] == "already_accepted"),
    );
    let mut other = ok.clone();
    other["data"] = json!({"different": true});
    expect("another task, same id", call(c, "send", other), &refused("id_taken"));
    expect(
        "a claim with the wrong secret",
        call(c, "claim", json!({"address": a, "secret": Secret::random(), "lease": 5})),
        &|r| matches!(r, Ok(v) if v["result"] == "bad_secret"),
    );
    expect(
        "a claim before the start",
        call(c, "claim", json!({"address": a, "secret": k, "lease": 5})),
        &|r| matches!(r, Ok(v) if v["result"] == "empty"),
    );
    expect(
        "a lookup by someone who is not the sender",
        call(c, "lookup", json!({"id": ok["id"], "receipt": Receipt::random()})),
        &|r| matches!(r, Ok(v) if v["state"] == "not_found"),
    );
    expect(
        "a lookup by the sender",
        call(c, "lookup", json!({"id": ok["id"], "receipt": ok["receipt"]})),
        &|r| matches!(r, Ok(v) if v["state"] == "scheduled"),
    );
    bad
}
