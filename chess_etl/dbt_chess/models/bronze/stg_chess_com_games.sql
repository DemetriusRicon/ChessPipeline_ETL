-- =============================================================================
-- stg_chess_com_games
-- Bronze Layer — Partidas Chess.com
--
-- Lê os arquivos Parquet da Bronze Layer via DuckDB e extrai os campos do raw_json.
-- =============================================================================

{{
  config(
    materialized = 'view',
    tags = ['bronze', 'chess_com']
  )
}}

WITH source AS (
    SELECT *
    FROM read_parquet(
        '/opt/airflow/data/bronze/chess_com/**/*.parquet',
        union_by_name = true
    )
),

validated AS (
    SELECT
        -- Identificação
        CAST(game_id        AS VARCHAR)     AS game_id,
        CAST(raw_json->>'$.url' AS VARCHAR)     AS url,

        -- Conteúdo da partida
        CAST(raw_json->>'$.pgn'          AS VARCHAR)     AS pgn,
        CAST(raw_json->>'$.time_control' AS VARCHAR)     AS time_control,
        CAST(raw_json->>'$.time_class'   AS VARCHAR)     AS time_class,
        CAST(raw_json->>'$.rules'        AS VARCHAR)     AS rules,

        -- Temporal
        to_timestamp((raw_json->>'$.end_time')::BIGINT)     AS end_time,
        CAST(source_month   AS VARCHAR)                     AS source_month,

        -- Metadado de ingestão
        CAST(ingestion_ts   AS TIMESTAMPTZ) AS ingestion_ts,

        -- Flags
        (raw_json->>'$.rated')::BOOLEAN AS is_rated,

        -- Jogador Branco
        LOWER(CAST(raw_json->>'$.white.username' AS VARCHAR)) AS white_username,
        (raw_json->>'$.white.rating')::INTEGER                  AS white_rating,
        CAST(raw_json->>'$.white.result' AS VARCHAR)            AS white_result,

        -- Jogador Preto
        LOWER(CAST(raw_json->>'$.black.username' AS VARCHAR)) AS black_username,
        (raw_json->>'$.black.rating')::INTEGER                  AS black_rating,
        CAST(raw_json->>'$.black.result' AS VARCHAR)            AS black_result

    FROM source

    -- Filtro de qualidade: apenas registros com game_id e pelo menos um jogador
    WHERE game_id IS NOT NULL
      AND (raw_json->>'$.white.username' IS NOT NULL OR raw_json->>'$.black.username' IS NOT NULL)
    {% if var('start_date', none) is not none and var('end_date', none) is not none %}
      AND to_timestamp((raw_json->>'$.end_time')::BIGINT) >= '{{ var("start_date") }}'::timestamptz
      AND to_timestamp((raw_json->>'$.end_time')::BIGINT) < ('{{ var("end_date") }}'::timestamptz + interval '1 day')
    {% endif %}
),

deduped AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY game_id
            ORDER BY ingestion_ts DESC
        ) AS row_num
    FROM validated
)

SELECT
    game_id,
    url,
    pgn,
    time_control,
    time_class,
    rules,
    end_time,
    source_month,
    ingestion_ts,
    is_rated,
    white_username,
    white_rating,
    white_result,
    black_username,
    black_rating,
    black_result

FROM deduped
WHERE row_num = 1
