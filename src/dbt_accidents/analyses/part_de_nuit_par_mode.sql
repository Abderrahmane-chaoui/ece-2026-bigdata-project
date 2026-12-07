-- Ad-hoc analysis (not materialised, not run by `dbt build`):
-- share of the killed or hospitalised people (KSI) injured at night, per travel mode.
-- Compile then run it with DuckDB:
--   uv run dbt compile --select part_de_nuit_par_mode
--   uv run duckdb -c ".read target/compiled/accidents/analyses/part_de_nuit_par_mode.sql"
select
    mode_usager,
    sum(tues_ou_hospitalises)                                           as tues_ou_hospitalises,
    sum(dont_de_nuit)                                                   as dont_de_nuit,
    round(100.0 * sum(dont_de_nuit) / sum(tues_ou_hospitalises), 1)     as part_de_nuit_pct
from read_parquet('{{ lake_path("gold", "tbh_par_tranche_horaire") }}')
group by mode_usager
order by part_de_nuit_pct desc
