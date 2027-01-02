-- Step 6: a worker can ask when there will be something to claim, and is told when something arrives.
--
-- Every consumer had to poll, or run on a timer, because the store could not say "nothing now, but at this time".
-- `ready` answers for one address: how many tasks can be claimed now, and when the next one becomes claimable (a start
-- time that has not come, or a lease that ends before its task does; null if none will): `next_at` as a time, and
-- `next_in`, the microseconds until then by the store's own clock, for a caller whose clock differs.
-- It changes nothing and takes the address's secret, as claim does. The answer is a hint to look, not a
-- promise: another worker may claim first, and a claim is still what decides.
--
-- A task arriving at an address also sends `raventree_arrival` with the address as its text, at commit. It
-- is only a nudge: a listener that misses one loses nothing but time, and asks `ready`. The service uses it to hold
-- a `wait` open. Senders, follow-ups and expiry notices are all inserts, so one trigger covers them.
--
-- Adds one function and one trigger. `0006-undo.sql` drops them.
--
-- Creating the trigger needs a lock on `task` that waits for every open write to end, and while it waits every new
-- write queues behind it. So the step asks for that lock for three seconds only: if something holds a transaction
-- open on `task`, the step fails, changes nothing, and can be run again.

set local lock_timeout = '3s';

create or replace function raventree.ready(r jsonb) returns jsonb language plpgsql stable as $$
declare
  v_addr uuid := (r->>'address')::uuid;
  v_n    bigint;
  v_next timestamptz;
begin
  if not raventree._auth(v_addr, r->>'secret') then
    return '{"result":"bad_secret"}';
  end if;
  select count(*) into v_n from raventree.task where address = v_addr and visible_at <= now() and expires_at > now();
  select min(visible_at) into v_next from raventree.task
   where address = v_addr and visible_at > now() and visible_at < expires_at;
  return jsonb_build_object('result', 'ready', 'ready', v_n, 'next_at', raventree._us(v_next),
    'next_in', (extract(epoch from (v_next - now())) * 1000000)::bigint);
end $$;

create or replace function raventree._arrived() returns trigger language plpgsql as $$
begin
  perform pg_notify('raventree_arrival', new.address::text);
  return null;
end $$;
drop trigger if exists task_arrived on raventree.task;
create trigger task_arrived after insert on raventree.task for each row execute function raventree._arrived();

insert into raventree.schema_step (n) values (6) on conflict do nothing;
