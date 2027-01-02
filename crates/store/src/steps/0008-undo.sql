-- Undo of step 8: step 1's `expire` again, so that a notice made from now on has an hour and then becomes a dead letter (and no notice is made into a
-- dead letter while it waits).
-- The `lifetime` rule stays as step 8 made it (a notice may have no end): notices already made, live now, keep having none and nothing is changed in any row;
-- the old `expire` does not look at them, so they are never made into dead letters and no alarm is made for them any more (read them with `peek`). The table
-- `notice_alarm` stays with its rows (it says which notices a person was told of, so that applying step 8 again does not tell them twice); its index of the pending ones goes. Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`); `schema_step` stays, minus row 8. Safe to run twice.

create or replace function raventree.expire(p_limit int) returns jsonb language plpgsql as $$
declare
  t        record;
  v_notice uuid;
  v_n      int := 0;
begin
  for t in
    select * from raventree.task where expires_at <= now() order by expires_at limit p_limit
    for update skip locked
  loop
    v_notice := gen_random_uuid();
    delete from raventree.task where id = t.id;
    insert into raventree.history (id, address, kind, not_before, expires_at, expiry_address, data,
                                   receipt_hash, request_hash, attempt, ended_at, outcome, notice_id)
    values (t.id, t.address, t.kind, t.not_before, t.expires_at, t.expiry_address, t.data,
            t.receipt_hash, t.request_hash, t.attempt, now(), 'expired', v_notice);
    insert into raventree.task (id, address, kind, not_before, expires_at, expiry_address, data)
    values (v_notice, t.expiry_address,
            case t.kind when 'task' then 'notice' else 'dead' end::raventree.kind,
            now(), case t.kind when 'task' then now() + interval '1 hour' else 'infinity' end,
            '00000000-0000-0000-0000-00000000dead',
            jsonb_build_object('expired', t.id, 'address', t.address, 'attempts', t.attempt));
    v_n := v_n + 1;
  end loop;
  return jsonb_build_object('result', 'expired', 'count', v_n);
end $$;

drop index if exists raventree.notice_alarm_pending;

delete from raventree.schema_step where n = 8;
