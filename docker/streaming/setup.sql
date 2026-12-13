\set ON_ERROR_STOP on
\getenv cdc_password MP_CDC_PASSWORD
BEGIN;
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='mp_cdc') THEN
    RAISE EXCEPTION 'mp_cdc already exists; inspect privileges/credentials before changing it';
  END IF;
  IF EXISTS (SELECT 1 FROM pg_publication WHERE pubname='mp_payment_txn_pub') THEN
    RAISE EXCEPTION 'publication already exists; inspect it instead of silently changing it';
  END IF;
END $$;
CREATE ROLE mp_cdc LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
SELECT format('ALTER ROLE mp_cdc PASSWORD %L', :'cdc_password') \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO mp_cdc', current_database()) \gexec
GRANT USAGE ON SCHEMA core TO mp_cdc;
GRANT SELECT ON core.payment_txn TO mp_cdc;
CREATE PUBLICATION mp_payment_txn_pub FOR TABLE core.payment_txn;
COMMIT;
