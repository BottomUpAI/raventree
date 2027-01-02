-- Step 8: an expiry notice has no end, and one that waits unread for an hour tells a person, once.
--
-- Until now a notice lived an hour like any task, and a notice nobody read in that hour expired too and became a dead letter. A dead letter names the
-- notice and not the task it was about, and the notice has no receipt, so nobody could read back what had expired: the work was lost, in the sense that
-- nothing in the store would ever bring it up again. That made the hour a reader may be away a hard limit. It is no longer: a notice waits at its address
-- until somebody finishes it, however long that takes. A reader that sleeps for a day makes things late, never lost.
--
-- What changes:
--   * `expire` makes a notice whose `expires_at` is infinity (a dead letter's own: nothing makes it end). A notice is never made into a dead letter by ending.
--   * But the hour is not forgotten: the dead letter was also what told a person that a reader had stopped (PROTOCOL promise 7). So `expire` also looks at
--     the live notices: one that has waited an hour since it was made (`not_before`), finished by nobody, gets ONE dead letter, in the shape the old one had
--     (`expired` is the notice, `address` is where it waits, `attempts` is how often it was handed out), plus three fields that name what the notice was
--     about: `task`, `task_address`, `task_attempts`. The notice stays where it is.
--   * `raventree.notice_alarm` has a row for each notice that has not been told of yet (`pending`: made with the notice) and for each that has (`told`, with the
--     letter's id), so that expiry, run twice or by two services at once, makes one letter for a notice. A pending row whose notice was finished is removed at
--     the next expiry. So what each expiry looks at is the notices younger than an hour and not finished, and however many older ones wait (a reader away for a
--     week), an idle pass costs the same.
--   * The `lifetime` rule lets a notice have no end, and still lets one have a finite end (an hour at most), so that notices made before this step are legal.
--     It is added NOT VALID: no row is looked at for it (every row that is there passes the old, stricter rule, so it passes the new), and it is enforced on every
--     insert and update from now on.
--   * Notices that are live now and still have an end lose it (below), so they do not lapse into dead letters either, and get a `pending` row.
--   * A call of `expire` that is already running on the step-7 function when this commits can still make one notice that has an end. The new `expire` does not
--     let it end: a notice whose end has come is made again as a notice with no end, the same data (so it names the same task) and the same start (so the hour it
--     has waited counts), never a dead letter.
--   * The scan for what is due says `expires_at < 'infinity'` too, which is what lets it use the index on ends (which leaves infinity out): notices and dead letters,
--     which wait for ever, are not looked at by it.
-- Dead letters that already exist stay where they are; nothing here makes them readable. A notice that is finished after its letter was made leaves the letter
-- (and its row) where they are: the person was told, and is told once.
--
-- A lease is cut at the task's end: with no end it is as long as asked, as for a dead letter (step 2). `peek` and `ready` already count a task whose end
-- is infinity (`expires_at > now()`). The index on ends leaves infinity out, so notices cost it nothing.
--
-- Safe to run on a live database in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`, or `raventree_store::upgrade`), and safe to run twice. It takes a lock on
-- `task` for the length of four statements (the rule, the notices that lose their end, the backfill of `notice_alarm`); the upgrade gives up after three seconds
-- if it cannot get the lock, and changes nothing. Once it has the lock it holds it for the time the scan of `task` for notices takes (measured in the runbook).
-- `0008-undo.sql` puts the old `expire` back: new notices have an end again. Notices already made keep having none, and are no longer looked at.

alter table raventree.task drop constraint if exists lifetime;
-- constraints:begin
--m:lifetime-8
alter table raventree.task add constraint lifetime check (case kind
    when 'dead' then expires_at = 'infinity'
    when 'notice' then expires_at = 'infinity' or (expires_at > not_before and expires_at - not_before <= interval '1 hour')
    else expires_at > not_before and expires_at - not_before <= interval '1 hour' end) not valid;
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

-- One row for each notice that is waiting to be told of (`pending`) or was (`told`, with the letter's id). Kept when the notice ends, if it was told of, so that a
-- letter is never made twice for one notice (also after an undo and this step again).
create table if not exists raventree.notice_alarm (
  notice  uuid primary key,
  state   text not null default 'pending' check (state in ('pending', 'told')),
  dead    uuid unique,
  made_at timestamptz,
  check ((state = 'told') = (dead is not null))
);
create index if not exists notice_alarm_pending on raventree.notice_alarm (notice) where state = 'pending';
insert into raventree.notice_alarm (notice) select id from raventree.task where kind = 'notice' on conflict do nothing;

create or replace function raventree.expire(p_limit int) returns jsonb language plpgsql as $$
declare
  t        record;
  v_notice uuid;
  v_dead   uuid;
  v_n      int := 0;
begin
  for t in
--m:expire-due-8
    select * from raventree.task where expires_at <= now() and expires_at < 'infinity' order by expires_at limit p_limit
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
    -- a task leaves a notice at its expiry address; a notice with an end (made by a call that began before this step) leaves a notice with none, that names the
    -- same task, where it waited, and keeps the time it was made (so that the hour it has waited is not forgiven)
    insert into raventree.task (id, address, kind, not_before, expires_at, expiry_address, data)
    values (v_notice, case t.kind when 'task' then t.expiry_address else t.address end, 'notice',
            case t.kind when 'task' then now() else t.not_before end, 'infinity',
            '00000000-0000-0000-0000-00000000dead',
            case t.kind when 'task' then jsonb_build_object('expired', t.id, 'address', t.address, 'attempts', t.attempt) else t.data end);
--/m
    insert into raventree.notice_alarm (notice) values (v_notice) on conflict do nothing;
    v_n := v_n + 1;
  end loop;

  -- A notice that was finished no longer waits to be told of.
  -- (at most `p_limit` of them, so that the health check, which asks for none, does none of this)
  delete from raventree.notice_alarm
   where notice in (select a.notice from raventree.notice_alarm a
                     where a.state = 'pending' and not exists (select 1 from raventree.task n where n.id = a.notice)
                     limit p_limit
                       for update skip locked);

  -- A notice that has waited an hour tells a person, once. The notice is not touched: it stays for its reader.
  for t in
--m:alarm-due-8
    select n.* from raventree.notice_alarm a join raventree.task n on n.id = a.notice
     where a.state = 'pending' and n.not_before <= now() - interval '1 hour'
     order by n.not_before limit p_limit
--/m
    for update of a, n skip locked
  loop
    v_dead := gen_random_uuid();
--m:alarm-once-8
    update raventree.notice_alarm set state = 'told', dead = v_dead, made_at = now() where notice = t.id;
--/m
--m:alarm-letter-8
    insert into raventree.task (id, address, kind, not_before, expires_at, expiry_address, data)
    values (v_dead, t.expiry_address, 'dead', now(), 'infinity', '00000000-0000-0000-0000-00000000dead',
            jsonb_build_object('expired', t.id, 'address', t.address, 'attempts', t.attempt,
                               'task', t.data -> 'expired', 'task_address', t.data -> 'address', 'task_attempts', t.data -> 'attempts'));
--/m
    v_n := v_n + 1;
  end loop;
  return jsonb_build_object('result', 'expired', 'count', v_n);
end $$;

insert into raventree.schema_step (n) values (8) on conflict do nothing;
