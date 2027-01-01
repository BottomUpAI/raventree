-- Step 3: a renewal never returns a lease past the task's own end, even one handed out before step 2.
--
-- Step 2 cut every new lease at the task's `expires_at`, but `renew` kept the larger of the lease already held and the new one. A lease
-- handed out under step 1 (an hour on a six-minute task) was therefore returned, unchanged, by a renewal made after step 2: the worker was
-- told it had time the task did not have. Now the result is also cut at `expires_at`. Nothing else changes.
--
-- Safe to run on a live database, in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`), and safe to run twice. It replaces one function.
-- `0003-undo.sql` puts step 2's back.

create or replace function raventree.renew(r jsonb) returns jsonb language plpgsql as $$
declare
  v_addr  uuid := (r->>'address')::uuid;
  v_until timestamptz;
begin
  if not raventree._auth(v_addr, r->>'secret') then
    return '{"result":"bad_secret"}';
  end if;
  update raventree.task
--m:renew-lease-3
     set leased_until = least(expires_at, greatest(leased_until, now() + (r->>'lease')::int * interval '1 second'))
--/m
   where id = (r->>'id')::uuid and address = v_addr and attempt = (r->>'attempt')::int
     and leased_until > now() and expires_at > now()
  returning leased_until into v_until;
  if not found then
    return '{"result":"late"}';
  end if;
  return jsonb_build_object('result', 'renewed', 'leased_until', raventree._us(v_until));
end $$;

insert into raventree.schema_step (n) values (3) on conflict do nothing;
