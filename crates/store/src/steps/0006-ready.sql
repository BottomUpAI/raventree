-- Step 6: a worker can ask when there will be something to claim.
--
-- Every consumer had to poll, or run on a timer, because the store could not say "nothing now, but at this time".
-- `ready` answers for one address: how many tasks can be claimed now, and when the next one becomes claimable (a start
-- time that has not come, or a lease that ends before its task does; null if none will): `next_at` as a time, and
-- `next_in`, the microseconds until then by the store's own clock, for a caller whose clock differs.
-- It changes nothing and takes the address's secret, as claim does. The answer is a hint to look, not a
-- promise: another worker may claim first, and a claim is still what decides.
--
-- There is no nudge from the database. An earlier draft of this step sent `NOTIFY` from a trigger on every insert, and a
-- transaction that notifies takes a lock on the whole database at commit and holds it until the commit is on disk, so every
-- send waited for every other: 32 clients sending went from 385 a second to 26 (measured; see the test
-- `commits_do_not_queue_behind_each_other`). A waiting worker is woken by the service when a send, a finish with follow-ups or
-- an expiry passed through it, and otherwise asks `ready` again within a second.
--
-- Adds one function and nothing else: no table lock, no trigger. `0006-undo.sql` drops it.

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

insert into raventree.schema_step (n) values (6) on conflict do nothing;
