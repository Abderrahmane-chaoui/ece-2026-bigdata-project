-- Data quality issues found in the RAW bronze files (number of affected rows).
-- Run: duckdb -c "SET VARIABLE b='s3://$KUBERNETES_NAMESPACE/accidents/bronze';" -c ".read src/verify/data_quality_report.sql"
with
c as (select * from read_csv(getvariable('b') || '/caract.csv',    header=true, all_varchar=true)),
l as (select * from read_csv(getvariable('b') || '/lieux.csv',     header=true, all_varchar=true)),
v as (select * from read_csv(getvariable('b') || '/vehicules.csv', header=true, all_varchar=true)),
u as (select * from read_csv(getvariable('b') || '/usagers.csv',   header=true, all_varchar=true))
select 'lieux: extra rows (>1 road per accident)' as issue,
       (select count(*) - count(distinct Num_Acc) from l) as rows_affected
union all select 'lieux: accidents with several roads', (select count(*) from (select Num_Acc from l group by 1 having count(*) > 1))
union all select 'lieux.nbv = #VALEURMULTI',            (select count(*) from l where nbv = '#VALEURMULTI')
union all select 'lieux.nbv = " -1" (space + unknown)', (select count(*) from l where nbv = ' -1')
union all select 'lieux.vma unknown (-1)',              (select count(*) from l where vma = '-1')
union all select 'lieux.vma < 10 km/h (input error)',   (select count(*) from l where try_cast(vma as int) between 0 and 9)
union all select 'lieux.lartpc always empty',           (select count(*) from l where lartpc is null)
union all select 'caract.com = 75056 (no arrondissement)', (select count(*) from c where com = '75056')
union all select 'usagers.an_nais empty',               (select count(*) from u where an_nais is null)
union all select 'usagers.sexe = -1',                   (select count(*) from u where sexe = '-1')
union all select 'usagers.actp = " -1" (leading space)',(select count(*) from u where actp = ' -1')
union all select 'usagers.actp letters A/B',            (select count(*) from u where actp in ('A', 'B'))
union all select 'ids with non-breaking spaces',        (select count(*) from u where id_usager like '%' || chr(160) || '%')
union all select 'vehicules.occutc empty',              (select count(*) from v where occutc is null);
