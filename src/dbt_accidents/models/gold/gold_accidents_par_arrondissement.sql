{{ config(location=lake_path('gold', 'accidents_par_arrondissement')) }}
-- Research question, part 3: where? Accidents and serious casualties per arrondissement.
with acc as (
    select arrondissement, count(*) as accidents
    from {{ ref('stg_caract') }}
    group by arrondissement
),

vic as (
    select
        arrondissement,
        count(*) filter (where est_tue_ou_hospitalise)                         as tues_ou_hospitalises,
        count(*) filter (where grav = 2)                                       as tues,
        count(*) filter (where est_tue_ou_hospitalise and mode_usager = 'Pieton') as pietons_tbh
    from {{ ref('usagers_enrichis') }}
    group by arrondissement
)

select
    acc.arrondissement,
    acc.accidents,
    coalesce(vic.tues_ou_hospitalises, 0)                                   as tues_ou_hospitalises,
    coalesce(vic.tues, 0)                                                   as tues,
    coalesce(vic.pietons_tbh, 0)                                            as pietons_tbh,
    round(100.0 * coalesce(vic.tues_ou_hospitalises, 0) / acc.accidents, 1) as tbh_pour_100_accidents
from acc
left join vic on acc.arrondissement is not distinct from vic.arrondissement
order by tues_ou_hospitalises desc
