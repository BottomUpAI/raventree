-- Undo of step 4: step 1's `send` again, as the only `send`. A send that asks for `existing` is then refused as `id_taken`, as before.
-- Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`). Nothing else changes; `schema_step` stays, minus row 4.

drop function raventree.send(jsonb);
drop function raventree._existing(uuid, bytea);
alter function raventree._send_plain(jsonb) rename to send;

delete from raventree.schema_step where n = 4;
