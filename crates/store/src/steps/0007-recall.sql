-- Step 7: a sender can read back its own task, data and all, whatever became of it.
--
-- `lookup` says what became of a task but not what it said, and once a task has expired only its notice is left
-- to the one who is told: the notice holds the task's id and nothing else. A consumer of notices (one that sends the
-- work again, or sends it on) could not know what it was sending. `recall` answers the holder of the receipt, as
-- `lookup` does, with the task's data, its state, how many claims it had, what it finished with, or the id of its
-- notice. A receipt is a secret the sender chose: nobody else can read a task back. It changes nothing.
--
-- Adds one function. Safe to run twice. `0007-undo.sql` drops it.

create or replace function raventree.recall(r jsonb) returns jsonb language plpgsql stable as $$
declare
  v_id   uuid := (r->>'id')::uuid;
  v_hash bytea := sha256(decode(r->>'receipt', 'hex'));
  t      record;
  h      record;
begin
  select not_before, leased_until, attempt, data into t from raventree.task where id = v_id and receipt_hash = v_hash;
  if found then
    return jsonb_build_object('result', 'recalled', 'data', t.data, 'attempts', t.attempt,
      'state', case when t.leased_until > now() then 'claimed' when t.not_before > now() then 'scheduled' else 'waiting' end);
  end if;
  select outcome, data, result, attempt, notice_id into h from raventree.history where id = v_id and receipt_hash = v_hash;
  if found then
    return jsonb_build_object('result', 'recalled', 'data', h.data, 'attempts', h.attempt, 'state', h.outcome,
      'finished_with', h.result, 'notice', h.notice_id);
  end if;
  return '{"result":"not_found"}';
end $$;

insert into raventree.schema_step (n) values (7) on conflict do nothing;
