{{ config(tags=['gold', 'partidas']) }}

-- Uma linha por partida MINHA nas duas plataformas, do meu ponto de vista
-- (minha cor, meu rating, meu resultado). Base das análises de "como eu jogo".
-- Só xadrez padrão. Horários no fuso de Brasília.
-- A abertura usa o nome do catálogo dim_eco nas duas plataformas, para ficarem comparáveis.

{% set usuario_chess_com = var('usuario_chess_com') | lower %}
{% set usuario_lichess   = var('usuario_lichess')   | lower %}
{% set empates_chess_com = "('agreed', 'repetition', 'stalemate', 'insufficient', '50move', 'timevsinsufficient')" %}

-- Intervalo sem jogar que encerra uma sessão.
{% set minutos_entre_sessoes = 30 %}

WITH chess_com AS (
    SELECT
        'chess_com'                                         AS plataforma,
        game_id,
        time_class                                          AS categoria_tempo,
        is_rated                                            AS ranqueada,
        -- O início da partida está no cabeçalho do PGN, em UTC. Sem ele, usa o fim.
        COALESCE(
            to_timestamp(
                substring(pgn from '\[UTCDate "([^"]+)"\]') || ' ' || substring(pgn from '\[UTCTime "([^"]+)"\]'),
                'YYYY.MM.DD HH24:MI:SS'
            )::timestamp,
            end_time
        )                                                   AS inicio_utc,
        white_username = '{{ usuario_chess_com }}'          AS joguei_de_brancas,
        CASE WHEN white_username = '{{ usuario_chess_com }}' THEN white_rating ELSE black_rating END AS meu_rating,
        CASE WHEN white_username = '{{ usuario_chess_com }}' THEN black_rating ELSE white_rating END AS rating_adversario,
        CASE WHEN white_username = '{{ usuario_chess_com }}' THEN white_result ELSE black_result END AS meu_codigo,
        CASE WHEN white_username = '{{ usuario_chess_com }}' THEN black_result ELSE white_result END AS codigo_adversario,
        substring(pgn from '\[ECO "([^"]+)"\]')             AS eco,
        (SELECT count(*) FROM regexp_matches(pgn, '\s\d+\.\s', 'g'))::integer AS numero_lances
    FROM {{ ref('stg_chess_com_games') }}
    WHERE '{{ usuario_chess_com }}' IN (white_username, black_username)
      AND rules = 'chess'
),

-- O Chess.com grava o rating de DEPOIS da partida (o Lichess grava o de antes).
-- Meu rating antes = o rating da minha partida anterior na mesma modalidade (exato).
-- Rating do adversário antes ≈ o de depois + a minha variação (estimativa: os pontos
-- que eu ganho são, na prática, os que ele perde).
chess_com_rating_antes AS (
    SELECT
        plataforma, game_id, categoria_tempo, ranqueada, inicio_utc, joguei_de_brancas,
        meu_codigo, codigo_adversario, eco, numero_lances,
        COALESCE(LAG(meu_rating) OVER modalidade, meu_rating)                        AS meu_rating,
        rating_adversario + (meu_rating - COALESCE(LAG(meu_rating) OVER modalidade, meu_rating)) AS rating_adversario
    FROM chess_com
    WINDOW modalidade AS (PARTITION BY categoria_tempo, ranqueada ORDER BY inicio_utc, game_id)
),

chess_com_resultado AS (
    SELECT
        *,
        CASE
            WHEN meu_codigo = 'win' THEN 'Vitória'
            WHEN meu_codigo IN {{ empates_chess_com }} THEN 'Empate'
            ELSE 'Derrota'
        END AS resultado,
        -- Quem perdeu carrega o motivo (checkmated, resigned...); no empate, os dois lados têm o mesmo código.
        CASE WHEN meu_codigo = 'win' THEN codigo_adversario ELSE meu_codigo END AS codigo_termino
    FROM chess_com_rating_antes
),

lichess AS (
    SELECT
        'lichess'                                           AS plataforma,
        game_id,
        speed                                               AS categoria_tempo,
        is_rated                                            AS ranqueada,
        created_at                                          AS inicio_utc,
        white_id = '{{ usuario_lichess }}'                  AS joguei_de_brancas,
        CASE WHEN white_id = '{{ usuario_lichess }}' THEN white_rating ELSE black_rating END AS meu_rating,
        CASE WHEN white_id = '{{ usuario_lichess }}' THEN black_rating ELSE white_rating END AS rating_adversario,
        CASE WHEN white_id = '{{ usuario_lichess }}' THEN white_result ELSE black_result END AS meu_codigo,
        status,
        opening_eco                                         AS eco,
        CEIL(cardinality(string_to_array(NULLIF(moves, ''), ' ')) / 2.0)::integer AS numero_lances
    FROM {{ ref('stg_lichess_games') }}
    WHERE '{{ usuario_lichess }}' IN (white_id, black_id)
      AND variant = 'standard'
),

partidas AS (
    SELECT
        plataforma, game_id, categoria_tempo, ranqueada, inicio_utc, joguei_de_brancas,
        meu_rating, rating_adversario, resultado,
        CASE
            WHEN resultado = 'Empate'                    THEN 'Empate'
            WHEN codigo_termino = 'checkmated'           THEN 'Xeque-mate'
            WHEN codigo_termino = 'resigned'             THEN 'Desistência'
            WHEN codigo_termino = 'timeout'              THEN 'Tempo esgotado'
            WHEN codigo_termino = 'abandoned'            THEN 'Abandono'
            ELSE 'Outros'
        END AS forma_termino,
        eco,
        numero_lances
    FROM chess_com_resultado

    UNION ALL

    SELECT
        plataforma, game_id, categoria_tempo, ranqueada, inicio_utc, joguei_de_brancas,
        meu_rating, rating_adversario,
        CASE meu_codigo WHEN 'win' THEN 'Vitória' WHEN 'draw' THEN 'Empate' ELSE 'Derrota' END AS resultado,
        CASE
            WHEN meu_codigo = 'draw'     THEN 'Empate'
            WHEN status = 'mate'         THEN 'Xeque-mate'
            WHEN status = 'resign'       THEN 'Desistência'
            WHEN status = 'outoftime'    THEN 'Tempo esgotado'
            -- No Lichess, "timeout" é o adversário que saiu da partida.
            WHEN status = 'timeout'      THEN 'Abandono'
            ELSE 'Outros'
        END AS forma_termino,
        eco,
        numero_lances
    FROM lichess
),

com_sessao AS (
    SELECT
        *,
        (inicio_utc AT TIME ZONE 'UTC') AT TIME ZONE 'America/Sao_Paulo' AS jogada_em,
        CASE
            WHEN LAG(inicio_utc) OVER janela IS NULL
              OR inicio_utc - LAG(inicio_utc) OVER janela > interval '{{ minutos_entre_sessoes }} minutes'
            THEN 1 ELSE 0
        END AS inicia_sessao
    FROM partidas
    WINDOW janela AS (PARTITION BY plataforma ORDER BY inicio_utc, game_id)
),

sessoes AS (
    SELECT
        *,
        SUM(inicia_sessao) OVER (PARTITION BY plataforma ORDER BY inicio_utc, game_id) AS numero_sessao
    FROM com_sessao
),

final AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY plataforma, numero_sessao ORDER BY inicio_utc, game_id) AS ordem_na_sessao,
        LAG(resultado) OVER (PARTITION BY plataforma, numero_sessao ORDER BY inicio_utc, game_id) AS resultado_anterior
    FROM sessoes
)

SELECT
    plataforma || ':' || game_id                            AS id_partida,
    plataforma,
    game_id,
    categoria_tempo,
    ranqueada,
    jogada_em,
    CASE EXTRACT(ISODOW FROM jogada_em)::int
        WHEN 1 THEN '1 Seg' WHEN 2 THEN '2 Ter' WHEN 3 THEN '3 Qua' WHEN 4 THEN '4 Qui'
        WHEN 5 THEN '5 Sex' WHEN 6 THEN '6 Sáb' ELSE '7 Dom'
    END                                                     AS dia_semana,
    EXTRACT(HOUR FROM jogada_em)::int                       AS hora,
    CASE WHEN joguei_de_brancas THEN 'Brancas' ELSE 'Pretas' END AS cor,
    meu_rating,
    rating_adversario,
    -- Positivo = adversário mais forte que eu.
    rating_adversario - meu_rating                          AS diferenca_rating,
    CASE
        WHEN rating_adversario - meu_rating >=  200 THEN '1 · 200+ mais forte'
        WHEN rating_adversario - meu_rating >=  100 THEN '2 · 100 a 199 mais forte'
        WHEN rating_adversario - meu_rating >=    0 THEN '3 · 0 a 99 mais forte'
        WHEN rating_adversario - meu_rating >  -100 THEN '4 · 1 a 99 mais fraco'
        WHEN rating_adversario - meu_rating >  -200 THEN '5 · 100 a 199 mais fraco'
        ELSE '6 · 200+ mais fraco'
    END                                                     AS faixa_adversario,
    resultado,
    CASE resultado WHEN 'Vitória' THEN 1 ELSE 0 END         AS vitoria,
    CASE resultado WHEN 'Vitória' THEN 1.0 WHEN 'Empate' THEN 0.5 ELSE 0.0 END AS pontos,
    forma_termino,
    eco,
    eco || ' · ' || dim_eco.nome                            AS abertura,
    numero_lances,
    numero_sessao,
    ordem_na_sessao,
    CASE WHEN ordem_na_sessao >= 10 THEN '10+' ELSE lpad(ordem_na_sessao::text, 2, '0') END AS ordem_na_sessao_faixa,
    CASE resultado_anterior
        WHEN 'Vitória' THEN 'Após vitória'
        WHEN 'Derrota' THEN 'Após derrota'
        WHEN 'Empate'  THEN 'Após empate'
        ELSE 'Primeira da sessão'
    END                                                     AS contexto_anterior
FROM final
LEFT JOIN {{ source('referencia', 'dim_eco') }} AS dim_eco ON dim_eco.eco_cod = final.eco
