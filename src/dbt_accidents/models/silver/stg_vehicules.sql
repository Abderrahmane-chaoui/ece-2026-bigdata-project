{{ config(location=lake_path('silver', 'vehicules')) }}
-- One row per vehicle, with its travel mode from the ref_catv seed.
with src as (
    select * from {{ source('bronze', 'vehicules') }}
),

typed as (
    select
        try_cast({{ clean_id('id_vehicule') }} as bigint)  as vehicule_id,
        try_cast({{ clean_id('Num_Acc') }} as bigint)      as accident_id,
        trim(num_veh)                                      as num_veh,
        {{ clean_code('catv') }}                           as catv,
        {{ clean_code('obs') }}                            as obstacle_fixe,
        {{ clean_code('obsm') }}                           as obstacle_mobile,
        {{ clean_code('choc') }}                           as point_choc,
        {{ clean_code('manv') }}                           as manoeuvre,
        {{ clean_code('motor') }}                          as motorisation
    from src
)

select
    typed.*,
    coalesce(ref.mode, 'Autre')  as mode_vehicule
from typed
left join {{ ref('ref_catv') }} as ref on ref.catv = typed.catv
where typed.vehicule_id is not null
qualify row_number() over (partition by typed.vehicule_id order by typed.vehicule_id) = 1
