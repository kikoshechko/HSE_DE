-- по умолчанию dbt склеивает схемы (public_ods), а мне нужны ровно stg / ods / snapshots
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
