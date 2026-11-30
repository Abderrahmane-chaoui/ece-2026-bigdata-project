{{ config(severity='warn') }}
-- External check against the official 2024 road safety report of the City of Paris
-- (source BAAC/ONISR): 4 191 accidents, 31 killed, 402 hospitalised.
-- Warn only: the figures depend on the published edition of the dataset.
with r as (
    select
        (select count(*) from {{ ref('stg_caract') }})                          as accidents,
        (select count(*) filter (where grav = 2) from {{ ref('stg_usagers') }}) as tues,
        (select count(*) filter (where grav = 3) from {{ ref('stg_usagers') }}) as hospitalises
)
select * from r
where accidents <> 4191 or tues <> 31 or hospitalises <> 402
