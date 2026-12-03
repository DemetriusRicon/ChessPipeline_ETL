"""Carga dos parquets nas tabelas RAW (public.raw_*) do banco Xadrez."""
import logging

import pandas as pd
from airflow.hooks.base import BaseHook
from sqlalchemy import bindparam, create_engine, text

from loaders.parquet_loader import limpar_datas_invalidas

logger = logging.getLogger(__name__)

ID_CONEXAO_POSTGRES = "chess_postgres_default"


def _uri_do_banco() -> str:
    uri = BaseHook.get_connection(ID_CONEXAO_POSTGRES).get_uri().split("?", 1)[0]
    for prefixo in ("postgres://", "postgresql://"):
        if uri.startswith(prefixo):
            return uri.replace(prefixo, "postgresql+psycopg2://", 1)
    return uri


def carregar_parquets_no_postgres(caminhos: list[str], tabela: str, schema: str = "public") -> int:
    """
    Carga idempotente: as partidas de cada arquivo são apagadas e reinseridas na
    mesma transação, então reprocessar um período nunca duplica partidas.
    Retorna quantas linhas foram carregadas.
    """
    if not caminhos:
        logger.info("Nenhum parquet para carregar em %s.%s", schema, tabela)
        return 0

    motor = create_engine(_uri_do_banco())
    apagar_partidas = text(
        f"DELETE FROM {schema}.{tabela} WHERE game_id IN :ids"
    ).bindparams(bindparam("ids", expanding=True))

    total = 0
    for caminho in caminhos:
        df = pd.read_parquet(caminho)
        if df.empty:
            continue

        # Protege a carga contra arquivos gravados com datas corrompidas.
        df = limpar_datas_invalidas(df)
        df = df.dropna(subset=["game_id"]).drop_duplicates(subset=["game_id"], keep="last")

        logger.info("Carregando %d linhas de %s em %s.%s", len(df), caminho, schema, tabela)
        try:
            with motor.begin() as conexao:
                conexao.execute(apagar_partidas, {"ids": df["game_id"].tolist()})
                df.to_sql(
                    name=tabela,
                    schema=schema,
                    con=conexao,
                    if_exists="append",
                    index=False,
                    chunksize=1000,
                    method="multi",
                )
        except Exception:
            logger.exception("Erro ao carregar %s em %s.%s", caminho, schema, tabela)
            raise
        total += len(df)

    logger.info("Total de %d linhas carregadas em %s.%s", total, schema, tabela)
    return total
