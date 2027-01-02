-- Step 4: a send may ask for the task that already exists, instead of being refused.
--
-- A sender who derives a task's id from something it already has (so that sending twice is harmless) meets one
-- more case than step 1 answers. The same request again is `already_accepted`; but the same id with a request
-- that differs in any way (a field changed, a later start) was refused as `id_taken`, and the sender could not
-- tell "my own task is there" from "somebody else's task has my id". A send that carries `"existing": "return"`
-- is answered instead with `exists`: where that task is now (scheduled, waiting, claimed, finished, expired) and
-- whether the sender holds its receipt (`yours`). Nothing in it is the task's data or result. Nothing is changed,
-- either way. A send without the field is answered as before. The field is not part of what makes two sends "the
-- same request": it is taken out before the request is hashed, so a send repeated with it, or without it, after a lost
-- answer is `already_accepted` and never `exists`.
--
-- Step 1's `send` stays, renamed, and does the work; the new `send` only looks at its refusal. Follow-ups sent by
-- `finish` go through the new one too. Safe to run on a live database, in one transaction
-- (`psql -1 -v ON_ERROR_STOP=1 -f`), and safe to run twice.
-- `0004-undo.sql` puts step 1's `send` back.

do $$ begin
  if to_regprocedure('raventree._send_plain(jsonb)') is null then
    alter function raventree.send(jsonb) rename to _send_plain;
  end if;
end $$;

create or replace function raventree._existing(p_id uuid, p_receipt bytea) returns jsonb language plpgsql stable as $$
declare
  t record;
  h record;
begin
  -- A dead letter has no end to report (its `expires_at` is infinity, which the answer cannot carry): it is not described,
  -- and the sender is refused as before.
  select not_before, expires_at, leased_until, receipt_hash into t from raventree.task where id = p_id;
  if found and t.expires_at = 'infinity' then
    return null;
  end if;
  if found then
    return jsonb_build_object('result', 'exists', 'yours', coalesce(t.receipt_hash = p_receipt, false),
      'state', case when t.leased_until > now() then 'claimed' when t.not_before > now() then 'scheduled' else 'waiting' end,
      'not_before', raventree._us(t.not_before), 'expires_at', raventree._us(t.expires_at));
  end if;
  select not_before, expires_at, outcome, receipt_hash into h from raventree.history where id = p_id;
  if found and h.expires_at = 'infinity' then
    return null;
  end if;
  if found then
    return jsonb_build_object('result', 'exists', 'yours', coalesce(h.receipt_hash = p_receipt, false), 'state', h.outcome,
      'not_before', raventree._us(h.not_before), 'expires_at', raventree._us(coalesce(h.expires_at, h.not_before)));
  end if;
  return null;
end $$;

create or replace function raventree.send(r jsonb) returns jsonb language plpgsql as $$
declare
  -- `existing` says what to do about a clash; it is not part of the task, so it is not part of what the store
  -- compares: the same task sent again is `already_accepted` whether or not either send asked.
--m:send-existing-hashed
  v_ans jsonb := raventree._send_plain(r - 'existing');
--/m
  v_old jsonb;
begin
--m:send-existing-4
  if v_ans->>'reason' = 'id_taken' and r->>'existing' = 'return' then
    v_old := raventree._existing((r->>'id')::uuid, sha256(decode(r->>'receipt', 'hex')));
    if v_old is not null then
      return v_old;
    end if;
  end if;
--/m
  return v_ans;
end $$;

insert into raventree.schema_step (n) values (4) on conflict do nothing;
