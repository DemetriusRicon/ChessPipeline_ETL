{{ config(tags=['gold', 'rating']) }}

-- Evolução mensal do MEU rating por plataforma e categoria de tempo.
-- Recriada por inteiro a cada execução a partir do histórico completo do staging.
-- Os nomes das colunas de saída são usados pelos gráficos do Superset.

{% set usuario_chess_com = var('usuario_chess_com') | lower %}
{% set usuario_lichess   = var('usuario_lichess')   | lower %}

WITH minhas_partidas_chess_com AS (
    SELECT
        'chess_com'                     AS platform,
        time_class                      AS time_category,
        DATE_TRUNC('month', end_time)   AS month,
        CASE
            WHEN white_username = '{{ usuario_chess_com }}' THEN white_rating
            WHEN black_username = '{{ usuario_chess_com }}' THEN black_rating
        END                             AS meu_rating
    FROM {{ ref('stg_chess_com_games') }}
    WHERE '{{ usuario_chess_com }}' IN (white_username, black_username)
),

minhas_partidas_lichess AS (
    SELECT
        'lichess'                       AS platform,
        speed                           AS time_category,
        DATE_TRUNC('month', created_at) AS month,
        CASE
            WHEN white_id = '{{ usuario_lichess }}' THEN white_rating
            WHEN black_id = '{{ usuario_lichess }}' THEN black_rating
        END                             AS meu_rating
    FROM {{ ref('stg_lichess_games') }}
    WHERE '{{ usuario_lichess }}' IN (white_id, black_id)
),

minhas_partidas AS (
    SELECT * FROM minhas_partidas_chess_com
    UNION ALL
    SELECT * FROM minhas_partidas_lichess
),

por_mes AS (
    SELECT
        platform,
        time_category,
        month,
        ROUND(AVG(meu_rating), 0) AS avg_rating,
        MIN(meu_rating)           AS min_rating,
        MAX(meu_rating)           AS max_rating,
        COUNT(*)                  AS games_played
    FROM minhas_partidas
    -- Só as categorias acompanhadas: daily, classical e variantes ficam de fora.
    WHERE time_category IN ('bullet', 'blitz', 'rapid')
      AND meu_rating IS NOT NULL
    GROUP BY platform, time_category, month
)

SELECT
    platform,
    time_category,
    month,
    avg_rating,
    min_rating,
    max_rating,
    games_played,
    avg_rating - LAG(avg_rating) OVER (
        PARTITION BY platform, time_category
        ORDER BY month
    ) AS rating_change_vs_prev_month
FROM por_mes
ORDER BY platform, time_category, month
