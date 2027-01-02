-- Undo of step 6: `ready` and the arrival nudge are gone. Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`); `schema_step` stays, minus row 6. Safe to run twice.
set local lock_timeout = '3s';
drop trigger if exists task_arrived on raventree.task;
drop function if exists raventree._arrived();
drop function if exists raventree.ready(jsonb);
delete from raventree.schema_step where n = 6;
