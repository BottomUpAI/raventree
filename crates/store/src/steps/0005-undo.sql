-- Undo of step 5: `peek` is gone. Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`); `schema_step` stays, minus row 5. Safe to run twice.
drop function if exists raventree.peek(jsonb);
delete from raventree.schema_step where n = 5;
