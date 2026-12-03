-- Falha se alguma partida tiver data fora de 2000..amanhã.
-- Pega erros de unidade (segundos x milissegundos) na conversão das datas.
SELECT 'chess_com' AS plataforma, game_id, end_time AS jogada_em
FROM {{ ref('stg_chess_com_games') }}
WHERE end_time < '2000-01-01' OR end_time > now() + interval '1 day'

UNION ALL

SELECT 'lichess', game_id, created_at
FROM {{ ref('stg_lichess_games') }}
WHERE created_at < '2000-01-01' OR created_at > now() + interval '1 day'
