-- Camada RAW no banco Xadrez. Idempotente: pode ser executado mais de uma vez.
-- O Airflow grava aqui; o dbt (dbt_chess_postgres) lê daqui.

CREATE TABLE IF NOT EXISTS public.raw_chess_com_games (
    game_id      text,
    raw_json     text,
    end_time     timestamptz,
    ingestion_ts timestamptz,   -- NULL = timestamp inválido descartado na carga (ver log TIMESTAMP_INVALIDO)
    source_month text
);

CREATE TABLE IF NOT EXISTS public.raw_lichess_games (
    game_id      text,
    raw_json     text,
    ingestion_ts timestamptz    -- NULL = timestamp inválido descartado na carga (ver log TIMESTAMP_INVALIDO)
);

-- Uma linha por partida: a carga apaga e reinsere as partidas de cada arquivo.
CREATE UNIQUE INDEX IF NOT EXISTS ux_raw_chess_com_games_game_id ON public.raw_chess_com_games (game_id);
CREATE UNIQUE INDEX IF NOT EXISTS ux_raw_lichess_games_game_id   ON public.raw_lichess_games (game_id);
