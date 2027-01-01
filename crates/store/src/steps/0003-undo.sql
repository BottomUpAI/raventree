-- Undo of step 3: step 2's `renew` again (it may return a lease handed out before step 2, past its task's end).
-- Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`). Nothing else changes; `schema_step` stays, minus row 3.

-- 3. Renew: never shortens a lease, never goes past the task's end.
create or replace function raventree.renew(r jsonb) returns jsonb language plpgsql as $$
declare
  v_addr  uuid := (r->>'address')::uuid;
  v_until timestamptz;
begin
  if not raventree._auth(v_addr, r->>'secret') then
    return '{"result":"bad_secret"}';
  end if;
  update raventree.task
--m:renew-lease-2
     set leased_until = greatest(leased_until, least(now() + (r->>'lease')::int * interval '1 second', expires_at))
--/m
   where id = (r->>'id')::uuid and address = v_addr and attempt = (r->>'attempt')::int
     and leased_until > now() and expires_at > now()
  returning leased_until into v_until;
  if not found then
    return '{"result":"late"}';
  end if;
  return jsonb_build_object('result', 'renewed', 'leased_until', raventree._us(v_until));
end $$;

delete from raventree.schema_step where n = 3;
