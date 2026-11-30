{{ config(location=lake_path('silver', 'usagers_enrichis')) }}
-- Person-level table joined with its accident and vehicle. The travel mode of a
-- pedestrian is "Pieton" (the vehicle attached to a pedestrian is the one that hit him).
select
    u.*,
    case when u.categorie_usager = 3 then 'Pieton'
         else coalesce(v.mode_vehicule, 'Autre') end   as mode_usager,
    v.catv,
    c.accident_date,
    c.heure,
    c.tranche_horaire,
    c.jour_semaine,
    c.arrondissement,
    c.luminosite,
    l.vitesse_max
from {{ ref('stg_usagers') }} as u
join {{ ref('stg_caract') }} as c using (accident_id)
left join {{ ref('stg_vehicules') }} as v using (vehicule_id)
left join {{ ref('stg_lieux') }} as l using (accident_id)
