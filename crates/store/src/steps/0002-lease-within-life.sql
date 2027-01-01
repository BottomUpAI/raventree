-- Step 2: a lease never goes past the task's own end.
--
-- Before this step `claim` and `renew` gave a worker the lease it asked for, even one that ran past
-- the task's `expires_at`. The protocol says expiry does not wait for a lease, so the worker held a
-- lease on a task that was about to be taken from it, and anything it told its own caller about
-- "time left" was wrong. Now `leased_until` is the earlier of "now plus the lease" and `expires_at`
-- (a dead letter has no end: its `expires_at` is infinity and the lease is as asked).
--
-- Safe to run on a live database, in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`, or
-- `raventree_store::upgrade`), and safe to run twice. It only replaces two functions and adds a
-- one-row-per-step table. Leases already handed out are not touched. `0002-undo.sql` puts step 1's
-- two functions back.

create table if not exists raventree.schema_step (
  n          int primary key,
  applied_at timestamptz not null default now()
);
insert into raventree.schema_step (n) values (1) on conflict do nothing;

-- 2. Claim, with the lease cut at the task's end.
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
--m:claim-where-2
    where address = v_addr and visible_at <= now() and expires_at > now()
--/m
    order by visible_at limit 1
    for update skip locked)
  update raventree.task k
--m:claim-lease-2
     set attempt = k.attempt + 1,
         leased_until = least(now() + (r->>'lease')::int * interval '1 second', k.expires_at)
--/m
    from c where k.id = c.id
  returning k.* into t;
  if not found then
    return '{"result":"empty"}';
  end if;
  return jsonb_build_object('result', 'claimed', 'task', raventree._worker_view(t));
end $$;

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

insert into raventree.schema_step (n) values (2) on conflict do nothing;
