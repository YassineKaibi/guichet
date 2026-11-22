-- Reset a sale: empty orders, set total and remaining to the given stock (D-068).
-- It also loads the initial stock on a new database.
--
--   psql -v stock=100 -f reset.sql
--
-- Run it as an owner of the tables, never with the gateway role (INV-9).
-- Without -v stock=..., or with a stock that is not a whole number of 0 or
-- more, it stops at the first error and changes nothing.

\set ON_ERROR_STOP on

\if :{?stock}
\else
  \warn 'reset.sql needs the stock: psql -v stock=N -f reset.sql'
\endif

BEGIN;
TRUNCATE orders;
DELETE FROM stock;
INSERT INTO stock (total, remaining)
    VALUES (CAST(:'stock' AS integer), CAST(:'stock' AS integer));
COMMIT;
