{{ config(tags=['staging', 'chess_com']) }}

-- Partidas do Chess.com com os campos do JSON bruto tipados. Histórico completo.
-- Datas em UTC, sem fuso (timestamp).

WITH origem AS (
    SELECT
        game_id,
        raw_json::jsonb AS dados,
        source_month,
        ingestion_ts
    FROM {{ source('raw', 'raw_chess_com_games') }}
    WHERE game_id IS NOT NULL
)

SELECT
    game_id::varchar                                            AS game_id,
    dados->>'url'                                               AS url,
    dados->>'pgn'                                               AS pgn,
    dados->>'time_control'                                      AS time_control,
    dados->>'time_class'                                        AS time_class,
    dados->>'rules'                                             AS rules,

    -- A PubAPI envia end_time em SEGUNDOS desde 1970.
    to_timestamp((dados->>'end_time')::bigint) AT TIME ZONE 'UTC' AS end_time,
    source_month::varchar                                       AS source_month,
    ingestion_ts,

    (dados->>'rated')::boolean                                  AS is_rated,

    lower(dados->'white'->>'username')                          AS white_username,
    (dados->'white'->>'rating')::integer                        AS white_rating,
    dados->'white'->>'result'                                   AS white_result,

    lower(dados->'black'->>'username')                          AS black_username,
    (dados->'black'->>'rating')::integer                        AS black_rating,
    dados->'black'->>'result'                                   AS black_result

FROM origem
WHERE dados->'white'->>'username' IS NOT NULL
   OR dados->'black'->>'username' IS NOT NULL
