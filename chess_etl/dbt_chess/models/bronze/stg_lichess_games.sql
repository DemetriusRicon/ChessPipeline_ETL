-- =============================================================================
-- stg_lichess_games
-- Bronze Layer — Partidas Lichess.org
--
-- Lê os arquivos Parquet da Bronze Layer via DuckDB e extrai os campos do raw_json.
-- =============================================================================

{{
  config(
    materialized = 'view',
    tags = ['bronze', 'lichess']
  )
}}

WITH source AS (
    SELECT *
    FROM read_parquet(
        '/opt/airflow/data/bronze/lichess/**/*.parquet',
        union_by_name = true
    )
),

validated AS (
    SELECT
        -- Identificação
        CAST(game_id        AS VARCHAR)     AS game_id,

        -- Metadados do jogo extraídos do JSON bruto
        CAST(raw_json->>'$.variant' AS VARCHAR)     AS variant,
        CAST(raw_json->>'$.speed'   AS VARCHAR)     AS speed,
        CAST(raw_json->>'$.perf'    AS VARCHAR)     AS perf,
        CAST(raw_json->>'$.status'  AS VARCHAR)     AS status,

        -- Temporal
        epoch_ms((raw_json->>'$.createdAt')::BIGINT) AS created_at,
        epoch_ms((raw_json->>'$.lastMoveAt')::BIGINT) AS last_move_at,

        -- Metadado de ingestão
        CAST(ingestion_ts   AS TIMESTAMPTZ) AS ingestion_ts,

        -- Flags
        (raw_json->>'$.rated')::BOOLEAN AS is_rated,

        -- Jogador Branco
        LOWER(CAST(raw_json->>'$.players.white.user.id' AS VARCHAR)) AS white_id,
        (raw_json->>'$.players.white.rating')::INTEGER                  AS white_rating,
        CAST(
            CASE
                WHEN raw_json->>'$.winner' IS NULL THEN 'draw'
                WHEN raw_json->>'$.winner' = 'white' THEN 'win'
                ELSE 'loss'
            END AS VARCHAR
        ) AS white_result,

        -- Jogador Preto
        LOWER(CAST(raw_json->>'$.players.black.user.id' AS VARCHAR)) AS black_id,
        (raw_json->>'$.players.black.rating')::INTEGER                  AS black_rating,
        CAST(
            CASE
                WHEN raw_json->>'$.winner' IS NULL THEN 'draw'
                WHEN raw_json->>'$.winner' = 'black' THEN 'win'
                ELSE 'loss'
            END AS VARCHAR
        ) AS black_result,

        -- Movimentos
        CAST(raw_json->>'$.moves' AS VARCHAR) AS moves,

        -- Relógio
        (raw_json->>'$.clock.initial')::INTEGER    AS clock_initial_secs,
        (raw_json->>'$.clock.increment')::INTEGER  AS clock_increment_secs,

        -- Duração total da partida em segundos
        CASE
            WHEN raw_json->>'$.lastMoveAt' IS NOT NULL AND raw_json->>'$.createdAt' IS NOT NULL
            THEN ((raw_json->>'$.lastMoveAt')::BIGINT - (raw_json->>'$.createdAt')::BIGINT) / 1000
            ELSE NULL
        END AS game_duration_secs

    FROM source

    -- Filtro de qualidade: game_id obrigatório
    WHERE game_id IS NOT NULL
    {% if var('start_date', none) is not none and var('end_date', none) is not none %}
      AND epoch_ms((raw_json->>'$.createdAt')::BIGINT) >= '{{ var("start_date") }}'::timestamptz
      AND epoch_ms((raw_json->>'$.createdAt')::BIGINT) < ('{{ var("end_date") }}'::timestamptz + interval '1 day')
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
