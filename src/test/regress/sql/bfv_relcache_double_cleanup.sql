-- Regression test for double cleanup in AtEOXact_RelationCache().
-- QE readers force-clear relcache entries at end of xact (MPP-3338).
-- Rebuilding a nailed relation during RelationIdCache seq scan may corrupt
-- the scan and crash with SIGSEGV in AtEOXact_cleanup().

-- start_ignore
create extension if not exists gp_inject_fault;
drop table if exists etl_list_tables_statistic;
drop table if exists src_1;
select gp_inject_fault('all', 'reset', dbid)
from gp_segment_configuration where role = 'p' and content >= 0;
-- end_ignore

create table src_1(id int, version_id int8) distributed by (id);
insert into src_1 select g, 1 from generate_series(1, 10) g;

create table etl_list_tables_statistic(
    table_name  varchar,
    count_rows  int8,
    version_id  int8,
    report_date timestamp
) distributed randomly;

-- Force catalog lookups during nailed relation EOXact cleanup on QE primaries.
-- start_ignore
select gp_inject_fault('relcache_eoxact_nailed_cleanup', 'skip', dbid)
from gp_segment_configuration where role = 'p' and content >= 0;
-- end_ignore

insert into etl_list_tables_statistic
select 'public.src_1', count(*), version_id, current_timestamp
from src_1
where version_id > 0 and version_id < 8849905
group by version_id;

-- Confirm the fault was actually hit on a QE during the end-of-xact scan.
select gp_inject_fault('relcache_eoxact_nailed_cleanup', 'status', dbid)
       like '%fault injection state:''completed''%' as fault_triggered_on_qe
from gp_segment_configuration where role = 'p' and content = 0;

-- start_ignore
select gp_inject_fault('relcache_eoxact_nailed_cleanup', 'reset', dbid)
from gp_segment_configuration where role = 'p' and content >= 0;
-- end_ignore

select count(*) from etl_list_tables_statistic;

-- start_ignore
drop table etl_list_tables_statistic;
drop table src_1;
-- end_ignore
