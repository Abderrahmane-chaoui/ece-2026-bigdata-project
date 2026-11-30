{{ config(location=lake_path('silver', 'caract')) }}
-- One row per accident, typed. Arrondissement derived from the INSEE code 751xx;
-- the generic Paris code 75056 is kept in com_insee but gives a NULL arrondissement.
with src as (
    select * from {{ source('bronze', 'caract') }}
),

typed as (
    select
        try_cast({{ clean_id('Num_Acc') }} as bigint)                                   as accident_id,
        make_date(try_cast(an as integer), try_cast(mois as integer), try_cast(jour as integer)) as accident_date,
        try_cast(split_part(trim(hrmn), ':', 1) as integer)                             as heure,
        try_cast(split_part(trim(hrmn), ':', 2) as integer)                             as minute,
        {{ clean_code('lum') }}                                                         as luminosite,
        trim(dep)                                                                       as dep,
        trim(com)                                                                       as com_insee,
        case when trim(com) between '75101' and '75120'
             then try_cast(right(trim(com), 2) as integer) end                         as arrondissement,
        {{ clean_code('agg') }} = 2                                                     as en_agglomeration,
        {{ clean_code('"int"') }}                                                       as type_intersection,
        {{ clean_code('atm') }}                                                         as meteo,
        {{ clean_code('col') }}                                                         as type_collision,
        nullif(regexp_replace(trim(adr), '\s+', ' ', 'g'), '')                          as adresse,
        try_cast(replace(lat, ',', '.') as double)                                      as latitude,
        try_cast(replace("long", ',', '.') as double)                                   as longitude
    from src
)

select
    *,
    dayname(accident_date)                                   as jour_semaine,
    case
        when heure < 7  then '00h-06h'
        when heure < 10 then '07h-09h'
        when heure < 16 then '10h-15h'
        when heure < 20 then '16h-19h'
        else '20h-23h'
    end                                                       as tranche_horaire
from typed
where accident_id is not null
qualify row_number() over (partition by accident_id order by accident_id) = 1
