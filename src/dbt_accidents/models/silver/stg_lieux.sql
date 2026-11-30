{{ config(location=lake_path('silver', 'lieux')) }}
-- The raw file has several rows per accident (one per road of an intersection).
-- The silver layer keeps one "main" road per accident: the named road with a known
-- speed limit first, then the smallest raw row id. nb_voies_impliquees keeps the count.
with src as (
    select * from {{ source('bronze', 'lieux') }}
),

typed as (
    select
        try_cast({{ clean_id('Num_Acc') }} as bigint)                  as accident_id,
        try_cast(__id as bigint)                                       as raw_row_id,
        {{ clean_code('catr') }}                                       as categorie_route,
        nullif(regexp_replace(trim(voie), '\s+', ' ', 'g'), '')        as voie,
        {{ clean_code('circ') }}                                       as regime_circulation,
        {{ clean_code('nbv') }}                                        as nb_voies,
        {{ clean_code('vosp') }}                                       as voie_reservee,
        {{ clean_code('prof') }}                                       as profil,
        {{ clean_code('plan') }}                                       as trace_plan,
        {{ clean_code('surf') }}                                       as etat_surface,
        {{ clean_code('infra') }}                                      as infrastructure,
        {{ clean_code('situ') }}                                       as situation,
        -- speed limits below 10 km/h (1, 2, 3, 5) are input errors
        case when {{ clean_code('vma') }} >= 10 then {{ clean_code('vma') }} end as vitesse_max
    from src
)

select
    * exclude (raw_row_id),
    count(*) over (partition by accident_id)  as nb_voies_impliquees
from typed
where accident_id is not null
qualify row_number() over (
    partition by accident_id
    order by (voie is null), (vitesse_max is null), raw_row_id
) = 1
