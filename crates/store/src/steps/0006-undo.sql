-- Undo of step 6: `ready` is gone. Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`); `schema_step` stays, minus row 6. Safe to run twice.
-- (An earlier draft of step 6 also made a NOTIFY trigger; if a database has one, it goes too. The test is a function lookup, not
-- `drop trigger if exists`, which would lock the task table even when there is nothing to drop.)
do $$ begin
  if to_regprocedure('raventree._arrived()') is not null then
    set local lock_timeout = '3s';
    drop trigger if exists task_arrived on raventree.task;
    drop function raventree._arrived();
  end if;
end $$;
drop function if exists raventree.ready(jsonb);
delete from raventree.schema_step where n = 6;
