SELECT version();
SELECT name, setting, unit, pending_restart FROM pg_settings
WHERE name IN ('wal_level','max_replication_slots','max_wal_senders','max_slot_wal_keep_size');
SELECT r.rolname,r.rolsuper,r.rolreplication,r.rolcreatedb,r.rolcreaterole,r.rolinherit
FROM pg_roles r WHERE rolname='mp_cdc';
SELECT * FROM pg_publication_tables WHERE pubname='mp_payment_txn_pub';
SELECT slot_name,plugin,slot_type,database,active,restart_lsn,confirmed_flush_lsn,
  wal_status,safe_wal_size,
  pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint AS retained_wal_bytes,
  pg_wal_lsn_diff(pg_current_wal_lsn(),confirmed_flush_lsn)::bigint AS unconfirmed_wal_bytes
FROM pg_replication_slots;
SELECT usename,application_name,state,sent_lsn,write_lsn,flush_lsn,replay_lsn
FROM pg_stat_replication;
