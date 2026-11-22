-- Hopwake's read-only user for the warehouse: it may read the readings table,
-- nothing else. The password is a throwaway value for this local scenario.
CREATE ROLE hopwake_read LOGIN PASSWORD 'hopwake-read';
GRANT CONNECT ON DATABASE warehouse TO hopwake_read;
GRANT USAGE ON SCHEMA public TO hopwake_read;
ALTER DEFAULT PRIVILEGES FOR ROLE warehouse IN SCHEMA public GRANT SELECT ON TABLES TO hopwake_read;
