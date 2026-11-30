{{ config(location=lake_path('gold', 'tbh_par_tranche_horaire')) }}
-- Research question, part 2: when do the serious casualties happen, per mode?
-- tbh = tues + blesses hospitalises. Share of night-time (luminosite 3-5) casualties.
select
    tranche_horaire,
    mode_usager,
    count(*)                                                    as tues_ou_hospitalises,
    count(*) filter (where grav = 2)                            as tues,
    count(*) filter (where luminosite in (3, 4, 5))             as dont_de_nuit
from {{ ref('usagers_enrichis') }}
where est_tue_ou_hospitalise
group by tranche_horaire, mode_usager
order by tranche_horaire, tues_ou_hospitalises desc
