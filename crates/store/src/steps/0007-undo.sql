-- Undo of step 7: `recall` is gone. Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`); `schema_step` stays, minus row 7.
drop function raventree.recall(jsonb);
delete from raventree.schema_step where n = 7;
