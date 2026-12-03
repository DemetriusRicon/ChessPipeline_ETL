{#
    Nome reservado pelo dbt. Usa o schema configurado ("staging", "gold") como está,
    em vez do padrão do dbt, que o concatena com o schema do profile ("staging_gold").
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
