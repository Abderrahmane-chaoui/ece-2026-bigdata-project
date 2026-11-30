{# Location of a Parquet file of the lake: $LAKE_ROOT/<layer>/<name>.parquet
   LAKE_ROOT is s3://<bucket>/accidents on Onyxia, a local folder in tests. #}
{% macro lake_path(layer, name) -%}
    {{ env_var('LAKE_ROOT') }}/{{ layer }}/{{ name }}.parquet
{%- endmacro %}

{# Cleans a raw BAAC code: trims spaces (" -1"), drops non-breaking spaces,
   turns "-1" (non renseigne), "" and "#VALEURMULTI" into NULL, casts to integer. #}
{% macro clean_code(col) -%}
    nullif(try_cast(nullif(trim(replace({{ col }}, chr(160), '')), '#VALEURMULTI') as integer), -1)
{%- endmacro %}

{# Identifiers such as "203 988 539" contain (non-breaking) spaces: keep digits only. #}
{% macro clean_id(col) -%}
    nullif(regexp_replace({{ col }}, '[^0-9]', '', 'g'), '')
{%- endmacro %}
