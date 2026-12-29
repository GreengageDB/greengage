CREATE EXTENSION IF NOT EXISTS gp_parallel_retrieve_cursor;

CREATE VIEW public.upgrade_cursor_endpoints AS
    SELECT sessionid FROM pg_catalog.gp_get_endpoints();
