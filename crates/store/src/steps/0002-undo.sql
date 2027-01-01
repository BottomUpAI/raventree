-- Undo of step 2: step 1's `claim` and `renew` again (a lease may again run past its task's end).
-- Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`). Nothing else changes; `schema_step` stays, minus row 2.

create or replace function raventree.claim(r jsonb) returns jsonb language plpgsql as $$
declare
  v_addr uuid := (r->>'address')::uuid;
  t      raventree.task;
begin
  if not raventree._auth(v_addr, r->>'secret') then
    return '{"result":"bad_secret"}';
  end if;
  with c as (
    select id from raventree.task
    where address = v_addr and visible_at <= now() and expires_at > now()
    order by visible_at limit 1
    for update skip locked)
  update raventree.task k
     set attempt = k.attempt + 1, leased_until = now() + (r->>'lease')::int * interval '1 second'
    from c where k.id = c.id
  returning k.* into t;
  if not found then
    return '{"result":"empty"}';
  end if;
  return jsonb_build_object('result', 'claimed', 'task', raventree._worker_view(t));
end $$;

create or replace function raventree.renew(r jsonb) returns jsonb language plpgsql as $$
declare
  v_addr  uuid := (r->>'address')::uuid;
  v_until timestamptz;
begin
  if not raventree._auth(v_addr, r->>'secret') then
    return '{"result":"bad_secret"}';
  end if;
  update raventree.task
     set leased_until = greatest(leased_until, now() + (r->>'lease')::int * interval '1 second')
   where id = (r->>'id')::uuid and address = v_addr and attempt = (r->>'attempt')::int
     and leased_until > now() and expires_at > now()
  returning leased_until into v_until;
  if not found then
    return '{"result":"late"}';
  end if;
  return jsonb_build_object('result', 'renewed', 'leased_until', raventree._us(v_until));
end $$;

delete from raventree.schema_step where n = 2;
