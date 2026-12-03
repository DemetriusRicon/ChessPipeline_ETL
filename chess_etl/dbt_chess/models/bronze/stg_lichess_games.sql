{{ config(tags=['bronze', 'lichess']) }}

-- Os parquets são acumulativos e a mesma partida pode aparecer mais de uma vez:
-- fica a versão ingerida por último.

WITH origem AS (
    SELECT *
    FROM read_parquet('/opt/airflow/data/bronze/lichess/**/*.parquet', union_by_name = true)
),

campos AS (
    SELECT
        CAST(game_id AS VARCHAR)                                        AS game_id,
        {{ texto_json(['variant']) }}                                   AS variant,
        {{ texto_json(['speed']) }}                                     AS speed,
        {{ texto_json(['perf']) }}                                      AS perf,
        {{ texto_json(['status']) }}                                    AS status,
        {{ ms_para_timestamp(texto_json(['createdAt'])) }}              AS created_at,
        {{ ms_para_timestamp(texto_json(['lastMoveAt'])) }}             AS last_move_at,
        CAST(ingestion_ts AS TIMESTAMPTZ)                               AS ingestion_ts,
        ({{ texto_json(['rated']) }})::BOOLEAN                          AS is_rated,
        LOWER({{ texto_json(['players', 'white', 'user', 'id']) }})     AS white_id,
        ({{ texto_json(['players', 'white', 'rating']) }})::INTEGER     AS white_rating,
        LOWER({{ texto_json(['players', 'black', 'user', 'id']) }})     AS black_id,
        ({{ texto_json(['players', 'black', 'rating']) }})::INTEGER     AS black_rating,
        -- Sem vencedor = empate.
        {{ texto_json(['winner']) }}                                    AS vencedor,
        {{ texto_json(['moves']) }}                                     AS moves,
        ({{ texto_json(['clock', 'initial']) }})::INTEGER               AS clock_initial_secs,
        ({{ texto_json(['clock', 'increment']) }})::INTEGER             AS clock_increment_secs
    FROM origem
    WHERE game_id IS NOT NULL
),

sem_duplicatas AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY game_id ORDER BY ingestion_ts DESC NULLS LAST) AS ordem
    FROM campos
    {% if var('data_inicio', none) and var('data_fim', none) %}
    WHERE created_at >= '{{ var("data_inicio") }}'::TIMESTAMPTZ
      AND created_at <  '{{ var("data_fim") }}'::TIMESTAMPTZ + INTERVAL 1 DAY
    {% endif %}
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
    moves,
    clock_initial_secs,
    clock_increment_secs
FROM sem_duplicatas
WHERE ordem = 1
