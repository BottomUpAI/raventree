//! Ways to break the store on purpose. The first test must fail on every one of them.
//!
//! A mutant replaces the text between `--m:marker` and `--/m` in schema.sql or a step. `strip_constraints`
//! removes the constraints and triggers altogether, to show that the test notices without them:
//! the database's checks and the test are two locks, and each is shown to hold on its own.

pub struct Mutant {
    pub name: &'static str,
    pub marker: &'static str,
    pub replacement: &'static str,
    pub what: &'static str,
}

pub const MUTANTS: &[Mutant] = &[
    Mutant {
        name: "finish-forgets-history",
        marker: "finish-history",
        replacement: "  delete from raventree.task where id = v_id;\n",
        what: "Finish deletes the task and never records what became of it",
    },
    Mutant {
        name: "expiry-only-deletes",
        marker: "expire-history-8",
        replacement: "    delete from raventree.task where id = t.id;\n",
        what: "Expire deletes the task and writes no history",
    },
    Mutant { name: "notice-dropped", marker: "expire-notice-8", replacement: "", what: "Expire writes history but sends no notice" },
    Mutant {
        name: "expires-early",
        marker: "expire-due-8",
        replacement:
            "    select * from raventree.task where expires_at <= now() + interval '3 seconds' order by expires_at limit p_limit\n",
        what: "Expire takes tasks three seconds before they are due",
    },
    Mutant {
        name: "not-before-ignored",
        marker: "claim-where-2",
        replacement: "    where address = v_addr and coalesce(leased_until, '-infinity') <= now() and expires_at > now()\n",
        what: "Claim ignores the start time",
    },
    Mutant {
        name: "lease-not-held",
        marker: "claim-lease-2",
        replacement: "     set attempt = k.attempt + 1, leased_until = now()\n",
        what: "Claim gives no lease, so the task is at once claimable again",
    },
    Mutant {
        name: "attempt-unchecked",
        marker: "finish-late",
        replacement: "  if t.leased_until <= now() or t.expires_at <= now() then return '{\"result\":\"late\"}'; end if;\n",
        what: "Finish does not compare the attempt number",
    },
    Mutant {
        name: "lease-end-unchecked",
        marker: "finish-late",
        replacement: "  if t.attempt <> v_att or t.expires_at <= now() then return '{\"result\":\"late\"}'; end if;\n",
        what: "Finish accepts an answer after its lease has ended, if no one else has claimed the task",
    },
    Mutant {
        name: "follow-ups-dropped",
        marker: "finish-follow-ups",
        replacement: "",
        what: "Finish ends the task and sends none of its follow-ups",
    },
    Mutant {
        name: "send-not-repeatable",
        marker: "send-repeat",
        replacement: "  if found then return '{\"result\":\"refused\",\"reason\":\"id_taken\"}'; end if;\n",
        what: "A send repeated after a lost answer is refused instead of recognised",
    },
    Mutant {
        name: "existing-is-part-of-the-request",
        marker: "send-existing-hashed",
        replacement: "  v_ans jsonb := raventree._send_plain(r);\n",
        what: "A send repeated with `existing` switched on or off is a different request: `exists`, not `already_accepted`",
    },
    Mutant {
        name: "lifetime-unchecked",
        marker: "lifetime-8",
        replacement: "alter table raventree.task add constraint lifetime check (true);\n",
        what: "The database accepts a task that lives longer than an hour",
    },
];

/// The schema with the named mutants applied (each must match exactly one marker) and, if asked,
/// without its constraints block.
pub fn apply(schema: &str, names: &[&str], strip_constraints: bool) -> Result<String, String> {
    let mut s = schema.to_string();
    for n in names {
        let m = MUTANTS.iter().find(|m| m.name == *n).ok_or_else(|| format!("no mutant called {n}"))?;
        let open = format!("--m:{}\n", m.marker);
        let i = s.find(&open).ok_or_else(|| format!("marker {} not found", m.marker))?;
        let j = i + s[i..].find("--/m\n").ok_or("unterminated marker")?;
        s.replace_range(i..j + 5, m.replacement);
    }
    if strip_constraints {
        // every block: the first is the schema's, a later step may add one of its own
        s.find("-- constraints:begin").ok_or("no constraints block")?;
        while let Some(i) = s.find("-- constraints:begin") {
            let end = "-- constraints:end\n";
            let j = i + s[i..].find(end).ok_or("unterminated constraints block")? + end.len();
            s.replace_range(i..j, "");
        }
    }
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_mutant_changes_the_schema_and_still_has_its_marker() {
        for m in MUTANTS {
            let out = apply(&raventree_store::full_schema(), &[m.name], false).unwrap();
            assert_ne!(out, raventree_store::full_schema(), "{} changed nothing", m.name);
            assert!(!out.contains(&format!("--m:{}\n", m.marker)));
        }
        let bare = apply(&raventree_store::full_schema(), &[], true).unwrap();
        assert!(!bare.contains("constraint trigger") && !bare.contains("add constraint"));
        assert!(bare.contains("create function raventree.send"));
    }
}
