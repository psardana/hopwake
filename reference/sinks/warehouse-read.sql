-- A read-only user for Hopwake's tap, which checks that the JDBC sink's
-- readings are in the table before it believes the sink's commits.
CREATE ROLE hopwake_read LOGIN PASSWORD 'hopwake-read';
GRANT CONNECT ON DATABASE warehouse TO hopwake_read;
GRANT USAGE ON SCHEMA public TO hopwake_read;
ALTER DEFAULT PRIVILEGES FOR ROLE warehouse IN SCHEMA public GRANT SELECT ON TABLES TO hopwake_read;
