-- Undo of step 6: `ready` and the arrival nudge are gone. Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`); `schema_step` stays, minus row 6.
drop trigger task_arrived on raventree.task;
drop function raventree._arrived();
drop function raventree.ready(jsonb);
delete from raventree.schema_step where n = 6;
