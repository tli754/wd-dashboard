{#
    Standard dbt custom schema macro: when a model sets `+schema:` (see
    dbt_project.yml), use that schema name exactly rather than the default
    dbt behaviour of concatenating it onto the target schema
    (e.g. `analytics_staging`). Keeps Snowflake schemas matching the
    RAW / STAGING / ANALYTICS / REPORTING layout in
    migrations/V1.0.0__init_wd_analytics.sql.
#}

{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}

        {{ default_schema }}

    {%- else -%}

        {{ custom_schema_name | trim }}

    {%- endif -%}

{%- endmacro %}
