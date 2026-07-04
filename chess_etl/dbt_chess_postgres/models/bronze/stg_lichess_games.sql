-- =============================================================================
-- stg_lichess_games
-- Bronze Layer — Partidas Lichess.org
--
-- Lê os dados brutos da tabela raw_lichess_games e extrai os campos do raw_json.
-- =============================================================================

{{
  config(
    materialized = 'view',
    tags = ['bronze', 'lichess']
  )
}}

WITH source AS (
    SELECT *
    FROM public.raw_lichess_games
),

validated AS (
    SELECT
        -- Identificação
        CAST(game_id        AS VARCHAR)     AS game_id,

        -- Metadados do jogo extraídos do JSON bruto
        CAST(raw_json::json->>'variant' AS VARCHAR)     AS variant,
        CAST(raw_json::json->>'speed'   AS VARCHAR)     AS speed,
        CAST(raw_json::json->>'perf'    AS VARCHAR)     AS perf,
        CAST(raw_json::json->>'status'  AS VARCHAR)     AS status,

        -- Temporal (timestamps em milissegundos convertidos para timestamptz)
        to_timestamp((raw_json::json->>'createdAt')::double precision / 1000.0) AT TIME ZONE 'UTC' AS created_at,
        to_timestamp((raw_json::json->>'lastMoveAt')::double precision / 1000.0) AT TIME ZONE 'UTC' AS last_move_at,

        -- Metadado de ingestão (coluna física da tabela raw)
        CAST(ingestion_ts   AS TIMESTAMPTZ) AS ingestion_ts,

        -- Flags
        (raw_json::json->>'rated')::boolean AS is_rated,

        -- Jogador Branco
        LOWER(CAST(raw_json::json->'players'->'white'->'user'->>'id' AS VARCHAR)) AS white_id,
        (raw_json::json->'players'->'white'->>'rating')::integer                  AS white_rating,
        CAST(
            CASE
                WHEN raw_json::json->>'winner' IS NULL THEN 'draw'
                WHEN raw_json::json->>'winner' = 'white' THEN 'win'
                ELSE 'loss'
            END AS VARCHAR
        ) AS white_result,

        -- Jogador Preto
        LOWER(CAST(raw_json::json->'players'->'black'->'user'->>'id' AS VARCHAR)) AS black_id,
        (raw_json::json->'players'->'black'->>'rating')::integer                  AS black_rating,
        CAST(
            CASE
                WHEN raw_json::json->>'winner' IS NULL THEN 'draw'
                WHEN raw_json::json->>'winner' = 'black' THEN 'win'
                ELSE 'loss'
            END AS VARCHAR
        ) AS black_result,

        -- Movimentos
        CAST(raw_json::json->>'moves' AS VARCHAR) AS moves,

        -- Relógio
        (raw_json::json->'clock'->>'initial')::integer    AS clock_initial_secs,
        (raw_json::json->'clock'->>'increment')::integer  AS clock_increment_secs,

        -- Duração total da partida em segundos
        CASE
            WHEN raw_json::json->>'lastMoveAt' IS NOT NULL AND raw_json::json->>'createdAt' IS NOT NULL
            THEN EXTRACT(EPOCH FROM (to_timestamp((raw_json::json->>'lastMoveAt')::double precision / 1000.0) AT TIME ZONE 'UTC')) -
                 EXTRACT(EPOCH FROM (to_timestamp((raw_json::json->>'createdAt')::double precision / 1000.0) AT TIME ZONE 'UTC'))
            ELSE NULL
        END AS game_duration_secs

    FROM source

    -- Filtro de qualidade: game_id obrigatório
    WHERE game_id IS NOT NULL
    {% if var('start_date', none) is not none and var('end_date', none) is not none %}
      AND to_timestamp((raw_json::json->>'createdAt')::double precision / 1000.0) AT TIME ZONE 'UTC' >= '{{ var("start_date") }}'::timestamptz
      AND to_timestamp((raw_json::json->>'createdAt')::double precision / 1000.0) AT TIME ZONE 'UTC' < ('{{ var("end_date") }}'::timestamptz + interval '1 day')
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
    variant,
    speed,
    perf,
    status,
    created_at,
    last_move_at,
    game_duration_secs,
    ingestion_ts,
    is_rated,
    white_id,
    white_rating,
    white_result,
    black_id,
    black_rating,
    black_result,
    moves,
    clock_initial_secs,
    clock_increment_secs

FROM deduped
WHERE row_num = 1
