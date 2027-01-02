-- Step 8: an expiry notice has no end.
--
-- Until now a notice lived an hour like any task, and a notice nobody read in that hour expired too and became a dead letter. A dead letter names the
-- notice and not the task it was about, and the notice has no receipt, so nobody could read back what had expired: the work was lost, in the sense that
-- nothing in the store would ever bring it up again. That made the hour the keeper may be away a hard limit. It is no longer: a notice waits at its address
-- until somebody finishes it, however long that takes. A keeper that sleeps for a day makes things late, never lost.
--
-- What changes:
--   * `expire` makes a notice whose `expires_at` is infinity (a dead letter's own: nothing makes it end). Nothing is ever made into a dead letter again.
--   * The `lifetime` rule lets a notice have no end, and still lets one have a finite end (an hour at most), so that notices made before this step are legal.
--   * Notices that are live now and still have an end lose it (below), so they do not lapse into dead letters either.
-- Dead letters that already exist stay where they are; nothing here makes them readable.
--
-- A lease is cut at the task's end: with no end it is as long as asked, as for a dead letter (step 2). `peek` and `ready` already count a task whose end
-- is infinity (`expires_at > now()`). The index on ends leaves infinity out, so notices cost it nothing.
--
-- Safe to run on a live database in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`, or `raventree_store::upgrade`), and safe to run twice. It takes a lock on
-- `task` for the length of two statements; the upgrade gives up after three seconds if it cannot get it, and changes nothing.
-- `0008-undo.sql` puts the old `expire` back: new notices have an end again. Notices already made keep having none.

alter table raventree.task drop constraint if exists lifetime;
-- constraints:begin
--m:lifetime-8
alter table raventree.task add constraint lifetime check (case kind
    when 'dead' then expires_at = 'infinity'
    when 'notice' then expires_at = 'infinity' or (expires_at > not_before and expires_at - not_before <= interval '1 hour')
    else expires_at > not_before and expires_at - not_before <= interval '1 hour' end);
--/m
-- constraints:end

-- the notices that are live and have an end lose it. A live task may change only its attempt and lease, so the rule that says so is switched off for this one
-- statement, in this transaction (it is the store's own step, never a client's).
do $$ begin
  if exists (select 1 from pg_trigger where tgrelid = 'raventree.task'::regclass and tgname = 'task_update') then
    alter table raventree.task disable trigger task_update;
    update raventree.task set expires_at = 'infinity' where kind = 'notice' and expires_at < 'infinity';
    alter table raventree.task enable trigger task_update;
  else
    update raventree.task set expires_at = 'infinity' where kind = 'notice' and expires_at < 'infinity';
  end if;
end $$;

create or replace function raventree.expire(p_limit int) returns jsonb language plpgsql as $$
declare
  t        record;
  v_notice uuid;
  v_n      int := 0;
begin
  for t in
--m:expire-due-8
    select * from raventree.task where expires_at <= now() order by expires_at limit p_limit
--/m
    for update skip locked
  loop
    v_notice := gen_random_uuid();
--m:expire-history-8
    delete from raventree.task where id = t.id;
    insert into raventree.history (id, address, kind, not_before, expires_at, expiry_address, data,
                                   receipt_hash, request_hash, attempt, ended_at, outcome, notice_id)
    values (t.id, t.address, t.kind, t.not_before, t.expires_at, t.expiry_address, t.data,
            t.receipt_hash, t.request_hash, t.attempt, now(), 'expired', v_notice);
--/m
--m:expire-notice-8
    insert into raventree.task (id, address, kind, not_before, expires_at, expiry_address, data)
    values (v_notice, t.expiry_address,
            case t.kind when 'task' then 'notice' else 'dead' end::raventree.kind,
            now(), 'infinity',
            '00000000-0000-0000-0000-00000000dead',
            jsonb_build_object('expired', t.id, 'address', t.address, 'attempts', t.attempt));
--/m
    v_n := v_n + 1;
  end loop;
  return jsonb_build_object('result', 'expired', 'count', v_n);
end $$;

insert into raventree.schema_step (n) values (8) on conflict do nothing;
