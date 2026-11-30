-- The gold aggregates must neither lose nor duplicate people: the totals per mode
-- must equal the totals of the silver layer. Returns a row (= failure) on mismatch.
with gold as (
    select sum(usagers_impliques) as usagers, sum(tues) as tues, sum(tues_ou_hospitalises) as tbh
    from {{ ref('gold_victimes_par_mode') }}
),
silver as (
    select count(*) as usagers,
           count(*) filter (where grav = 2) as tues,
           count(*) filter (where grav in (2, 3)) as tbh
    from {{ ref('stg_usagers') }}
)
select * from gold, silver
where gold.usagers <> silver.usagers or gold.tues <> silver.tues or gold.tbh <> silver.tbh
