-- "What if the dataset were 100x larger?" measured on the Onyxia service (2 CPUs, 2 GB).
-- The raw usagers and vehicules files are replicated 100 times (replica id r keeps the
-- join keys unique), written as CSV and as Parquet, then the gold query is timed on both.
-- Run from the repository root after `bash src/run_pipeline.sh verify` (bronze_local/):
--   duckdb -c ".read src/benchmark/scale_x100.sql"
.timer off
create or replace temp table u as select * from read_csv('bronze_local/usagers.csv', header=true, all_varchar=true);
create or replace temp table v as select * from read_csv('bronze_local/vehicules.csv', header=true, all_varchar=true);
copy (select r, u.* from u, range(100) t(r)) to '/tmp/usagers_x100.csv' (header);
copy (select r, v.* from v, range(100) t(r)) to '/tmp/vehicules_x100.csv' (header);
copy (select * from read_csv('/tmp/usagers_x100.csv', header=true, all_varchar=true)) to '/tmp/usagers_x100.parquet';
copy (select * from read_csv('/tmp/vehicules_x100.csv', header=true, all_varchar=true)) to '/tmp/vehicules_x100.parquet';
select 'usagers x100 rows' as metric, count(*)::varchar as value from '/tmp/usagers_x100.parquet';
.timer on
.print '-- gold query on CSV x100'
select case when u.catu = '3' then 'Pieton' when v.catv in ('1','80') then 'Velo' when v.catv in ('50','60') then 'EDP'
            when v.catv in ('2','30','31','32','33','34','41','42','43') then '2RM/3RM' when v.catv in ('3','7','10') then 'VL/VU'
            when v.catv in ('13','14','15','16','17','37','38','39','40') then 'PL/TC' else 'Autre' end as mode,
       count(*) as usagers, count(*) filter (where trim(u.grav) in ('2','3')) as tbh
from read_csv('/tmp/usagers_x100.csv', header=true, all_varchar=true) u
left join read_csv('/tmp/vehicules_x100.csv', header=true, all_varchar=true) v
  on u.r = v.r and regexp_replace(u.id_vehicule, '[^0-9]', '', 'g') = regexp_replace(v.id_vehicule, '[^0-9]', '', 'g')
group by 1 order by tbh desc;
.print '-- gold query on Parquet x100'
select case when u.catu = '3' then 'Pieton' when v.catv in ('1','80') then 'Velo' when v.catv in ('50','60') then 'EDP'
            when v.catv in ('2','30','31','32','33','34','41','42','43') then '2RM/3RM' when v.catv in ('3','7','10') then 'VL/VU'
            when v.catv in ('13','14','15','16','17','37','38','39','40') then 'PL/TC' else 'Autre' end as mode,
       count(*) as usagers, count(*) filter (where trim(u.grav) in ('2','3')) as tbh
from '/tmp/usagers_x100.parquet' u
left join '/tmp/vehicules_x100.parquet' v
  on u.r = v.r and regexp_replace(u.id_vehicule, '[^0-9]', '', 'g') = regexp_replace(v.id_vehicule, '[^0-9]', '', 'g')
group by 1 order by tbh desc;
.timer off
.shell ls -l --block-size=K /tmp/usagers_x100.csv /tmp/usagers_x100.parquet /tmp/vehicules_x100.csv /tmp/vehicules_x100.parquet
