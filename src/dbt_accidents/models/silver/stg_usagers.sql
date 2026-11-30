{{ config(location=lake_path('silver', 'usagers')) }}
-- One row per person involved. Codes -1 / blank become NULL, the birth year is
-- validated (age between 0 and 105) and the pedestrian action code keeps its
-- letters (A, B) which are valid values of the 2024 nomenclature.
with src as (
    select * from {{ source('bronze', 'usagers') }}
),

typed as (
    select
        try_cast({{ clean_id('id_usager') }} as bigint)    as usager_id,
        try_cast({{ clean_id('Num_Acc') }} as bigint)      as accident_id,
        try_cast({{ clean_id('id_vehicule') }} as bigint)  as vehicule_id,
        trim(num_veh)                                      as num_veh,
        {{ clean_code('place') }}                          as place,
        {{ clean_code('catu') }}                           as categorie_usager,
        {{ clean_code('grav') }}                           as grav,
        {{ clean_code('sexe') }}                           as sexe,
        {{ clean_code('an_nais') }}                        as annee_naissance,
        {{ clean_code('trajet') }}                         as motif_trajet,
        {{ clean_code('secu1') }}                          as equipement_secu_1,
        {{ clean_code('locp') }}                           as localisation_pieton,
        nullif(nullif(trim(actp), '-1'), '')               as action_pieton,
        {{ clean_code('etatp') }}                          as pieton_seul
    from src
)

select
    typed.*,
    g.gravite,
    case when 2024 - annee_naissance between 0 and 105
         then 2024 - annee_naissance end                         as age,
    grav in (2, 3)                                               as est_tue_ou_hospitalise
from typed
left join {{ ref('ref_gravite') }} as g using (grav)
where usager_id is not null
qualify row_number() over (partition by usager_id order by usager_id) = 1
