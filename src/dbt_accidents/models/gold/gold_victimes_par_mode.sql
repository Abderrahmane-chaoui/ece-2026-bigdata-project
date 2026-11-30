{{ config(location=lake_path('gold', 'victimes_par_mode')) }}
-- Research question, part 1: which travel modes concentrate the killed and
-- seriously injured (hospitalised) people in Paris in 2024?
with base as (
    select
        mode_usager,
        count(*)                                     as usagers_impliques,
        count(*) filter (where grav = 2)             as tues,
        count(*) filter (where grav = 3)             as blesses_hospitalises,
        count(*) filter (where grav = 4)             as blesses_legers,
        count(*) filter (where grav = 1)             as indemnes,
        count(*) filter (where grav in (2, 3))       as tues_ou_hospitalises
    from {{ ref('usagers_enrichis') }}
    group by mode_usager
)

select
    mode_usager,
    usagers_impliques,
    tues,
    blesses_hospitalises,
    blesses_legers,
    indemnes,
    tues_ou_hospitalises,
    round(100.0 * tues_ou_hospitalises / usagers_impliques, 1)        as taux_gravite_pct,
    round(100.0 * tues / sum(tues) over (), 1)                         as part_des_tues_pct,
    round(100.0 * tues_ou_hospitalises / sum(tues_ou_hospitalises) over (), 1) as part_des_tbh_pct
from base
order by tues_ou_hospitalises desc
