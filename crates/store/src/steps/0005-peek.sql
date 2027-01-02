-- Step 5: look at what waits at an address without claiming any of it.
--
-- Until now the only way to see a waiting task was to claim it, which starts a lease, counts an attempt, and (if
-- the looker does not finish it) hides the task from the real worker for the length of the lease. `peek` answers
-- with the live tasks at an address, oldest start first, and changes nothing. It takes the address's own secret,
-- as claim does (and shows what claim could still take: a task past its deadline is not listed): knowing an address lets you send to it, not read from it. It shows a task's data, its kind
-- (`task`, `notice` or `dead`), its state, and never its expiry address.
--
-- Adds one function. Safe to run on a live database in one transaction; `0005-undo.sql` drops it.

create or replace function raventree.peek(r jsonb) returns jsonb language plpgsql stable as $$
declare
  v_addr  uuid := (r->>'address')::uuid;
  v_limit int := least(greatest((r->>'limit')::bigint, 0), 200);
  v_tasks jsonb;
  v_total bigint;
begin
  if not raventree._auth(v_addr, r->>'secret') then
    return '{"result":"bad_secret"}';
  end if;
  select count(*) into v_total from raventree.task where address = v_addr and expires_at > now();
  select coalesce(jsonb_agg(raventree._worker_view(t) || jsonb_build_object(
           'kind', t.kind, 'leased_until', raventree._us(t.leased_until),
           'state', case when t.leased_until > now() then 'claimed' when t.not_before > now() then 'scheduled' else 'waiting' end)
         order by t.not_before, t.id), '[]')
    into v_tasks
    from (select * from raventree.task where address = v_addr and expires_at > now() order by not_before, id limit v_limit) t;
  return jsonb_build_object('result', 'tasks', 'tasks', v_tasks, 'total', v_total);
end $$;

insert into raventree.schema_step (n) values (5) on conflict do nothing;
