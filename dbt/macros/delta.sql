{#
  Helpers for reading the Spark-written Delta tables from DuckDB.

  The delta extension has to be loaded into every DuckDB connection, hence the
  on-run-start hook in dbt_project.yml. delta_source() then builds a scan over a
  table path so models never hardcode a filesystem layout.
#}

{% macro load_delta_extension() %}
  {% do run_query("INSTALL delta; LOAD delta;") %}
  {% do log("delta extension loaded", info=true) %}
{% endmacro %}


{% macro delta_source(layer, table) %}
  {%- set root = env_var('LAKEHOUSE_WAREHOUSE', '/home/nirav/pharma-data/warehouse') -%}
  delta_scan('{{ root }}/{{ layer }}/{{ table }}')
{% endmacro %}


{#
  Surrogate key.

  Must produce the SAME value as src/gold/keys.py, because facts built by Spark
  and models built by dbt have to join to each other. Spark uses
  abs(xxhash64(concat_ws('||', ...))) with nulls coalesced to '<<NULL>>'.
  DuckDB's hash() is a different function, so this deliberately does NOT try to
  reproduce the Spark key - dbt models key on the natural key instead, and the
  reconciliation tests compare on natural keys rather than surrogates.
#}
{% macro natural_key(columns) %}
  concat_ws('||'
  {%- for c in columns -%}
    , coalesce(cast({{ c }} as varchar), '<<NULL>>')
  {%- endfor -%}
  )
{% endmacro %}
