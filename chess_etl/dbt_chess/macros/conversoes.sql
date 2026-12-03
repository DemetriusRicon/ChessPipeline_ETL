{# Campo (aninhado) do JSON bruto como texto. Ex.: ['white', 'username'] → $.white.username #}
{% macro texto_json(campos) %}
    (raw_json->>'$.{{ campos | join('.') }}')
{% endmacro %}

{# Lichess: createdAt / lastMoveAt em MILISSEGUNDOS. #}
{% macro ms_para_timestamp(valor) %}
    epoch_ms(({{ valor }})::BIGINT)
{% endmacro %}

{# Chess.com: end_time em SEGUNDOS. #}
{% macro segundos_para_timestamp(valor) %}
    to_timestamp(({{ valor }})::BIGINT)
{% endmacro %}
