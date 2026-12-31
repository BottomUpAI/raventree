-- Raventree store, schema version 1.
--
-- Every operation is one function, so one call is one transaction. Each takes one JSON request and
-- returns one JSON answer shaped like the Rust enums in raventree-types.
--
-- Lines between `--m:name` and `--/m` are places where the first test breaks the store on purpose
-- (crates/soak/src/mutants.rs); they are plain comments to Postgres.
--
-- Rules that must hold are written as constraints and triggers, between the "constraints" markers
-- below, so a bug in a function turns into a refused transaction instead of a wrong state.
-- The functions follow the constraints; they do not replace them.

create schema raventree;

-- microseconds since the epoch <-> timestamptz. Infinity has no number: it is null.
create function raventree._us(t timestamptz) returns bigint language sql immutable as
$$ select case when t = 'infinity' then null else (extract(epoch from t) * 1000000)::bigint end $$;

create function raventree._ts(us bigint) returns timestamptz language sql immutable as
$$ select 'epoch'::timestamptz + us * interval '1 microsecond' $$;

-- Addresses. The secret is stored only as its hash; null means nobody can claim yet.
create table raventree.address (
  id          uuid primary key,
  secret_hash bytea check (octet_length(secret_hash) = 32)
);
-- Where the notices of expired notices go. An operator issues its secret.
insert into raventree.address (id) values ('00000000-0000-0000-0000-00000000dead');

create type raventree.kind as enum ('task', 'notice', 'dead');

-- Live tasks: sent, not yet ended.
create table raventree.task (
  id             uuid primary key,
  address        uuid not null references raventree.address,
  kind           raventree.kind not null default 'task',
  not_before     timestamptz not null,
  expires_at     timestamptz not null,
  expiry_address uuid not null references raventree.address,
  data           jsonb not null,
  receipt_hash   bytea,
  request_hash   bytea,
  attempt        int not null default 0,
  leased_until   timestamptz,
  -- when it can next be claimed: its start, or the end of the lease it was last given
  visible_at     timestamptz generated always as (coalesce(leased_until, not_before)) stored
);
create index task_claim on raventree.task (address, visible_at);
create index task_expiry on raventree.task (expires_at) where expires_at < 'infinity';

-- Ended tasks: what became of each, exactly once.
create table raventree.history (
  id             uuid primary key,
  address        uuid not null,
  kind           raventree.kind not null,
  not_before     timestamptz not null,
  expires_at     timestamptz not null,
  expiry_address uuid not null,
  data           jsonb not null,
  receipt_hash   bytea,
  request_hash   bytea,
  attempt        int not null,
  ended_at       timestamptz not null,
  outcome        text not null,
  result         jsonb,
  notice_id      uuid unique
);

-- constraints:begin
alter table raventree.task
--m:lifetime
  add constraint lifetime check (case kind
    when 'dead' then expires_at = 'infinity'
    else expires_at > not_before and expires_at - not_before <= interval '1 hour' end),
--/m
  -- 64 KB of compact JSON; jsonb prints a space after each colon and comma, so the backstop is twice that
  add constraint payload check (octet_length(data::text) <= 131072),
  add constraint hashes check (kind <> 'task' or (octet_length(receipt_hash) = 32 and octet_length(request_hash) = 32)),
  add constraint leased check ((attempt = 0) = (leased_until is null));

alter table raventree.history
  add constraint payload check (octet_length(data::text) <= 131072 and octet_length(result::text) <= 131072),
  add constraint outcome check (outcome in ('finished', 'expired')),
  add constraint shape check ((outcome = 'finished') = (result is not null) and (outcome = 'expired') = (notice_id is not null)),
  -- nothing is finished once it is due to expire, and nothing expires before it is due
  add constraint finished_in_time check (outcome <> 'finished' or ended_at < expires_at),
  add constraint expired_when_due check (outcome <> 'expired' or ended_at >= expires_at);

-- Only a claim may change a live task, and only its attempt and lease.
create function raventree._task_update() returns trigger language plpgsql as $$
begin
  if (new.id, new.address, new.kind, new.not_before, new.expires_at, new.expiry_address, new.data, new.receipt_hash, new.request_hash)
     is distinct from
     (old.id, old.address, old.kind, old.not_before, old.expires_at, old.expiry_address, old.data, old.receipt_hash, old.request_hash)
     or new.attempt <> old.attempt + 1 and new.attempt <> old.attempt then
    raise exception 'a live task may change only its attempt and lease' using errcode = '23514';
  end if;
  return new;
end $$;
create trigger task_update before update on raventree.task for each row execute function raventree._task_update();

create function raventree._history_frozen() returns trigger language plpgsql as $$
begin
  raise exception 'history is not edited' using errcode = '23514';
end $$;
create trigger history_frozen before update on raventree.history for each row execute function raventree._history_frozen();

-- At commit: an id is live or ended, never both; nothing leaves the table without history;
-- every expiry has its notice.
create function raventree._check_commit() returns trigger language plpgsql as $$
begin
  if tg_table_name = 'task' and tg_op = 'INSERT' then
    if exists (select 1 from raventree.history where id = new.id) then
      raise exception 'task % is already in history', new.id using errcode = '23514';
    end if;
  elsif tg_table_name = 'task' then
    if not exists (select 1 from raventree.history where id = old.id) then
      raise exception 'task % left the table without a record', old.id using errcode = '23514';
    end if;
  else
    if exists (select 1 from raventree.task where id = new.id) then
      raise exception 'task % is in history and still live', new.id using errcode = '23514';
    end if;
    if new.outcome = 'expired' and not exists (
         select 1 from raventree.task where id = new.notice_id
         union all select 1 from raventree.history where id = new.notice_id) then
      raise exception 'task % expired without a notice', new.id using errcode = '23514';
    end if;
  end if;
  return null;
end $$;
create constraint trigger task_in after insert on raventree.task deferrable initially deferred
  for each row execute function raventree._check_commit();
create constraint trigger task_out after delete on raventree.task deferrable initially deferred
  for each row execute function raventree._check_commit();
create constraint trigger history_in after insert on raventree.history deferrable initially deferred
  for each row execute function raventree._check_commit();
-- constraints:end

create function raventree._auth(p_address uuid, p_secret text) returns boolean language sql stable as
$$ select exists (select 1 from raventree.address where id = p_address and secret_hash = sha256(decode(p_secret, 'hex'))) $$;

create function raventree._worker_view(t raventree.task) returns jsonb language sql immutable as
$$ select jsonb_build_object(
     'id', t.id, 'address', t.address, 'not_before', raventree._us(t.not_before),
     'expires_at', case when t.expires_at = 'infinity' then '"never"'::jsonb
                        else jsonb_build_object('at', raventree._us(t.expires_at)) end,
     'data', t.data, 'attempt', t.attempt, 'leased_until', raventree._us(t.leased_until)) $$;

-- Operator: make an address, or give one a new secret.
create function raventree.issue(p_address uuid, p_secret text) returns void language sql as
$$ insert into raventree.address (id, secret_hash) values (p_address, sha256(decode(p_secret, 'hex')))
   on conflict (id) do update set secret_hash = excluded.secret_hash $$;

-- 1. Send. The same request again is answered the same way; a different task with the same id is refused.
create function raventree.send(r jsonb) returns jsonb language plpgsql as $$
declare
  v_id    uuid := (r->>'id')::uuid;
  v_hash  bytea := sha256(convert_to(r::text, 'UTF8'));
  v_start jsonb := r->'start';
  v_nb    timestamptz;
  v_exp   timestamptz;
  v_old   record;
  v_n     int;
begin
  select request_hash, not_before, expires_at into v_old from raventree.task where id = v_id;
  if not found then
    select request_hash, not_before, expires_at into v_old from raventree.history where id = v_id;
  end if;
--m:send-repeat
  if found then
    if v_old.request_hash = v_hash then
      return jsonb_build_object('result', 'already_accepted',
        'not_before', raventree._us(v_old.not_before), 'expires_at', raventree._us(v_old.expires_at));
    end if;
    return '{"result":"refused","reason":"id_taken"}';
  end if;
--/m

  v_nb := case
    when v_start = '"now"'::jsonb then now()
    when v_start ? 'in' then now() + (v_start->>'in')::bigint * interval '1 second'
    else raventree._ts((v_start->>'at')::bigint) end;
  v_exp := v_nb + (r->>'lifetime')::int * interval '1 second';
  if v_exp <= now() then
    return '{"result":"refused","reason":"already_expired"}';
  end if;
  if v_nb > now() + interval '100 years' then
    return '{"result":"refused","reason":"start_too_far"}';
  end if;
  -- An address exists once an operator has issued its secret. The dead-letter address is the
  -- store's own: nobody sends to it, and nobody may name it to be told of an expiry.
  if not exists (select 1 from raventree.address
                 where id = (r->>'address')::uuid and secret_hash is not null
                   and id <> '00000000-0000-0000-0000-00000000dead') then
    return '{"result":"refused","reason":"unknown_address"}';
  end if;
  if not exists (select 1 from raventree.address
                 where id = (r->>'expiry_address')::uuid and secret_hash is not null
                   and id <> '00000000-0000-0000-0000-00000000dead') then
    return '{"result":"refused","reason":"unknown_expiry_address"}';
  end if;

  insert into raventree.task (id, address, not_before, expires_at, expiry_address, data, receipt_hash, request_hash)
  values (v_id, (r->>'address')::uuid, v_nb, v_exp, (r->>'expiry_address')::uuid, r->'data',
          sha256(decode(r->>'receipt', 'hex')), v_hash)
  on conflict (id) do nothing;
  get diagnostics v_n = row_count;
  if v_n = 0 then
    -- another send of this id committed while we were checking, and may even have ended since
    select request_hash, not_before, expires_at into v_old from raventree.task where id = v_id;
    if not found then
      select request_hash, not_before, expires_at into v_old from raventree.history where id = v_id;
    end if;
    if v_old.request_hash = v_hash then
      return jsonb_build_object('result', 'already_accepted',
        'not_before', raventree._us(v_old.not_before), 'expires_at', raventree._us(v_old.expires_at));
    end if;
    return '{"result":"refused","reason":"id_taken"}';
  end if;
  return jsonb_build_object('result', 'accepted', 'not_before', raventree._us(v_nb), 'expires_at', raventree._us(v_exp));
end $$;

-- 2. Claim. One waiting task whose start has come, for a limited time. The row lock is held only
-- for this statement; the lease is the column.
create function raventree.claim(r jsonb) returns jsonb language plpgsql as $$
declare
  v_addr uuid := (r->>'address')::uuid;
  t      raventree.task;
begin
  if not raventree._auth(v_addr, r->>'secret') then
    return '{"result":"bad_secret"}';
  end if;
  with c as (
    select id from raventree.task
--m:claim-where
    where address = v_addr and visible_at <= now() and expires_at > now()
--/m
    order by visible_at limit 1
    for update skip locked)
  update raventree.task k
--m:claim-lease
     set attempt = k.attempt + 1, leased_until = now() + (r->>'lease')::int * interval '1 second'
--/m
    from c where k.id = c.id
  returning k.* into t;
  if not found then
    return '{"result":"empty"}';
  end if;
  return jsonb_build_object('result', 'claimed', 'task', raventree._worker_view(t));
end $$;

-- 3. Renew. Only the current attempt, while its lease runs; never shortens a lease.
create function raventree.renew(r jsonb) returns jsonb language plpgsql as $$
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

-- 4. Finish. Late answers (an old attempt, an ended lease, a task past its expiry) are refused.
-- Follow-ups and the move to history are one transaction.
create function raventree.finish(r jsonb) returns jsonb language plpgsql as $$
declare
  v_addr uuid := (r->>'address')::uuid;
  v_id   uuid := (r->>'id')::uuid;
  v_att  int := (r->>'attempt')::int;
  t      raventree.task;
  fu     jsonb;
  v_ans  jsonb;
  v_i    int := 0;
  v_err  jsonb;
begin
  if not raventree._auth(v_addr, r->>'secret') then
    return '{"result":"bad_secret"}';
  end if;
  select * into t from raventree.task where id = v_id and address = v_addr for update;
  if not found then
    if exists (select 1 from raventree.history
               where id = v_id and address = v_addr and outcome = 'finished' and attempt = v_att) then
      return '{"result":"already_finished"}';
    end if;
    return '{"result":"late"}';
  end if;
--m:finish-late
  if t.attempt <> v_att or t.leased_until <= now() or t.expires_at <= now() then
    return '{"result":"late"}';
  end if;
--/m

--m:finish-follow-ups
  if jsonb_array_length(r->'follow_ups') > 0 then
    begin
      for fu in select * from jsonb_array_elements(r->'follow_ups') loop
        v_ans := raventree.send(fu);
        if v_ans->>'result' not in ('accepted', 'already_accepted') then
          raise exception using errcode = 'RV001', message = jsonb_build_object('index', v_i, 'reason', v_ans->>'reason')::text;
        end if;
        v_i := v_i + 1;
      end loop;
    exception when sqlstate 'RV001' then
      v_err := sqlerrm::jsonb;
      return jsonb_build_object('result', 'follow_up_refused', 'index', v_err->'index', 'reason', v_err->'reason');
    end;
  end if;
--/m

--m:finish-history
  with gone as (delete from raventree.task where id = v_id returning *)
  insert into raventree.history (id, address, kind, not_before, expires_at, expiry_address, data,
                                 receipt_hash, request_hash, attempt, ended_at, outcome, result)
  select id, address, kind, not_before, expires_at, expiry_address, data,
         receipt_hash, request_hash, attempt, now(), 'finished', r->'result'
  from gone;
--/m
  return '{"result":"finished"}';
end $$;

-- 5. Expire. Done by the store alone: each due task moves to history and its notice is sent,
-- in one transaction, so a task expires once and has one notice. The notice's id is random, not
-- derived from the task's: a sender who could predict it could send a task with that id first and
-- make every expiry after it fail. A notice that expires becomes a dead letter, which never expires.
create function raventree.expire(p_limit int) returns jsonb language plpgsql as $$
declare
  t        record;
  v_notice uuid;
  v_n      int := 0;
begin
  for t in
--m:expire-due
    select * from raventree.task where expires_at <= now() order by expires_at limit p_limit
--/m
    for update skip locked
  loop
    v_notice := gen_random_uuid();
--m:expire-history
    delete from raventree.task where id = t.id;
    insert into raventree.history (id, address, kind, not_before, expires_at, expiry_address, data,
                                   receipt_hash, request_hash, attempt, ended_at, outcome, notice_id)
    values (t.id, t.address, t.kind, t.not_before, t.expires_at, t.expiry_address, t.data,
            t.receipt_hash, t.request_hash, t.attempt, now(), 'expired', v_notice);
--/m
--m:expire-notice
    insert into raventree.task (id, address, kind, not_before, expires_at, expiry_address, data)
    values (v_notice, t.expiry_address,
            case t.kind when 'task' then 'notice' else 'dead' end::raventree.kind,
            now(), case t.kind when 'task' then now() + interval '1 hour' else 'infinity' end,
            '00000000-0000-0000-0000-00000000dead',
            jsonb_build_object('expired', t.id, 'address', t.address, 'attempts', t.attempt));
--/m
    v_n := v_n + 1;
  end loop;
  return jsonb_build_object('result', 'expired', 'count', v_n);
end $$;

-- 6. Look up. Only the holder of the receipt the sender chose.
create function raventree.lookup(r jsonb) returns jsonb language plpgsql as $$
declare
  v_id   uuid := (r->>'id')::uuid;
  v_hash bytea := sha256(decode(r->>'receipt', 'hex'));
  t      record;
  h      record;
begin
  select not_before, leased_until, attempt into t
    from raventree.task where id = v_id and receipt_hash = v_hash;
  if found then
    if t.leased_until > now() then
      return jsonb_build_object('state', 'claimed', 'attempt', t.attempt, 'leased_until', raventree._us(t.leased_until));
    elsif t.not_before > now() then
      return jsonb_build_object('state', 'scheduled', 'not_before', raventree._us(t.not_before));
    end if;
    return '{"state":"waiting"}';
  end if;
  select outcome, result, notice_id into h from raventree.history where id = v_id and receipt_hash = v_hash;
  if found then
    if h.outcome = 'finished' then
      return jsonb_build_object('state', 'finished', 'result', h.result);
    end if;
    return jsonb_build_object('state', 'expired', 'notice', h.notice_id);
  end if;
  return '{"state":"not_found"}';
end $$;
