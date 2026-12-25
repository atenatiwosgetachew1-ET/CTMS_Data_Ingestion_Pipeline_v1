# Control-plane migrations

`schema.sql` is migration `0001_baseline`. Until the first deployed environment applies it, schema changes may still go into `schema.sql`. After that, `schema.sql` is frozen: the migrator refuses to run if an applied file's checksum changes.

Add each later change as `NNNN_short_name.sql` in this directory, numbered from `0002` without gaps. Write statements idempotently (`IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS`), because the isolated development stack re-applies every file on each command. All pending files run in one transaction, so `CREATE INDEX CONCURRENTLY` and other non-transactional statements are not supported. Never edit or delete a file once it has been applied anywhere; write a new migration instead.

Migrations must stay additive: a rolled-back release keeps running on a schema migrated by a newer one. Removing or renaming a column or table needs a staged plan (stop using it in one release, remove it in a later one) agreed before it ships.
