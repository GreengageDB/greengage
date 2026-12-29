DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_extension WHERE extname = 'gp_parallel_retrieve_cursor') THEN
        RAISE EXCEPTION 'gp_parallel_retrieve_cursor survived binary upgrade';
    END IF;
END;
$$;

-- The view must now work with the built-in function.
SELECT count(*) FROM public.upgrade_cursor_endpoints;

-- Remove the view before the second dump so both snapshots match.
DROP VIEW public.upgrade_cursor_endpoints;
