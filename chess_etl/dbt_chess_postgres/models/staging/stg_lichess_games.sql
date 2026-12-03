{{ config(tags=['staging', 'lichess']) }}

-- Partidas do Lichess com os campos do JSON bruto tipados. Histórico completo.
-- Datas em UTC, sem fuso (timestamp).

WITH origem AS (
    SELECT
        game_id,
        raw_json::jsonb AS dados,
        ingestion_ts
    FROM {{ source('raw', 'raw_lichess_games') }}
    WHERE game_id IS NOT NULL
),

campos AS (
    SELECT
        game_id::varchar                                AS game_id,
        dados->>'variant'                               AS variant,
        dados->>'speed'                                 AS speed,
        dados->>'perf'                                  AS perf,
        dados->>'status'                                AS status,

        -- O Lichess envia datas em MILISSEGUNDOS desde 1970.
        to_timestamp((dados->>'createdAt')::bigint  / 1000.0) AT TIME ZONE 'UTC' AS created_at,
        to_timestamp((dados->>'lastMoveAt')::bigint / 1000.0) AT TIME ZONE 'UTC' AS last_move_at,

        ingestion_ts,
        (dados->>'rated')::boolean                      AS is_rated,

        lower(dados->'players'->'white'->'user'->>'id') AS white_id,
        (dados->'players'->'white'->>'rating')::integer AS white_rating,
        lower(dados->'players'->'black'->'user'->>'id') AS black_id,
        (dados->'players'->'black'->>'rating')::integer AS black_rating,
        -- Sem vencedor = empate.
        dados->>'winner'                                AS vencedor,

        -- Só vem nas partidas extraídas com opening=true.
        dados->'opening'->>'eco'                        AS opening_eco,
        dados->'opening'->>'name'                       AS opening_name,

        dados->>'moves'                                 AS moves,
        (dados->'clock'->>'initial')::integer           AS clock_initial_secs,
        (dados->'clock'->>'increment')::integer         AS clock_increment_secs
    FROM origem
)

SELECT
    game_id,
    variant,
    speed,
    perf,
    status,
    created_at,
    last_move_at,
    EXTRACT(EPOCH FROM (last_move_at - created_at)) AS game_duration_secs,
    ingestion_ts,
    is_rated,
    white_id,
    white_rating,
    CASE WHEN vencedor IS NULL THEN 'draw' WHEN vencedor = 'white' THEN 'win' ELSE 'loss' END AS white_result,
    black_id,
    black_rating,
    CASE WHEN vencedor IS NULL THEN 'draw' WHEN vencedor = 'black' THEN 'win' ELSE 'loss' END AS black_result,
    opening_eco,
    opening_name,
    moves,
    clock_initial_secs,
    clock_increment_secs
FROM campos
