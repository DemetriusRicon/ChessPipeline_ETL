{#
    Dá leitura ao papel do Superset nos schemas que o dbt acabou de construir.
    Necessário a cada execução porque a gold é recriada do zero.
#}
{% macro conceder_leitura(papel, schemas_construidos) %}
    {% for schema in schemas_construidos %}
        GRANT USAGE ON SCHEMA {{ schema }} TO {{ papel }};
        GRANT SELECT ON ALL TABLES IN SCHEMA {{ schema }} TO {{ papel }};
        ALTER DEFAULT PRIVILEGES IN SCHEMA {{ schema }} GRANT SELECT ON TABLES TO {{ papel }};
    {% endfor %}
{% endmacro %}
