-- Undo of step 4: step 1's `send` again, as the only `send`. A send that asks for `existing` is then refused as `id_taken`, as before.
-- Run in one transaction (`psql -1 -v ON_ERROR_STOP=1 -f`). Nothing else changes; `schema_step` stays, minus row 4.
-- Safe to run twice: the second run finds `_send_plain` gone and does nothing (it must not drop the `send` the first run put back).

do $$ begin
  if to_regprocedure('raventree._send_plain(jsonb)') is not null then
    drop function raventree.send(jsonb);
    alter function raventree._send_plain(jsonb) rename to send;
  end if;
end $$;
drop function if exists raventree._existing(uuid, bytea);

delete from raventree.schema_step where n = 4;
