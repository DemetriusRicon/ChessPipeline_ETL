{{ config(tags=['bronze', 'chess_com']) }}

-- Os parquets são acumulativos e a mesma partida pode aparecer mais de uma vez:
-- fica a versão ingerida por último.

WITH origem AS (
    SELECT *
    FROM read_parquet('/opt/airflow/data/bronze/chess_com/**/*.parquet', union_by_name = true)
),

campos AS (
    SELECT
        CAST(game_id AS VARCHAR)                                AS game_id,
        {{ texto_json(['url']) }}                               AS url,
        {{ texto_json(['pgn']) }}                               AS pgn,
        {{ texto_json(['time_control']) }}                      AS time_control,
        {{ texto_json(['time_class']) }}                        AS time_class,
        {{ texto_json(['rules']) }}                             AS rules,
        {{ segundos_para_timestamp(texto_json(['end_time'])) }} AS end_time,
        CAST(source_month AS VARCHAR)                           AS source_month,
        CAST(ingestion_ts AS TIMESTAMPTZ)                       AS ingestion_ts,
        ({{ texto_json(['rated']) }})::BOOLEAN                  AS is_rated,
        LOWER({{ texto_json(['white', 'username']) }})          AS white_username,
        ({{ texto_json(['white', 'rating']) }})::INTEGER        AS white_rating,
        {{ texto_json(['white', 'result']) }}                   AS white_result,
        LOWER({{ texto_json(['black', 'username']) }})          AS black_username,
        ({{ texto_json(['black', 'rating']) }})::INTEGER        AS black_rating,
        {{ texto_json(['black', 'result']) }}                   AS black_result
    FROM origem
    WHERE game_id IS NOT NULL
      AND ({{ texto_json(['white', 'username']) }} IS NOT NULL OR {{ texto_json(['black', 'username']) }} IS NOT NULL)
),

sem_duplicatas AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY game_id ORDER BY ingestion_ts DESC NULLS LAST) AS ordem
    FROM campos
    {% if var('data_inicio', none) and var('data_fim', none) %}
    WHERE end_time >= '{{ var("data_inicio") }}'::TIMESTAMPTZ
      AND end_time <  '{{ var("data_fim") }}'::TIMESTAMPTZ + INTERVAL 1 DAY
    {% endif %}
)

SELECT * EXCLUDE (ordem)
FROM sem_duplicatas
WHERE ordem = 1
