"""Gravação das partidas em parquet: um arquivo por plataforma, usuário e mês."""

from __future__ import annotations

import logging
import os
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

# Os nomes das colunas são o contrato com as tabelas public.raw_* e com o dbt.
SCHEMA_CHESS_COM = pa.schema([
    pa.field("game_id", pa.string()),
    pa.field("raw_json", pa.string()),
    pa.field("end_time", pa.timestamp("us", tz="UTC")),
    pa.field("ingestion_ts", pa.timestamp("us", tz="UTC")),
    pa.field("source_month", pa.string()),
])

SCHEMA_LICHESS = pa.schema([
    pa.field("game_id", pa.string()),
    pa.field("raw_json", pa.string()),
    pa.field("ingestion_ts", pa.timestamp("us", tz="UTC")),
])

COLUNAS_DE_DATA = ("end_time", "ingestion_ts")
DATA_MINIMA_VALIDA = pd.Timestamp("2000-01-01", tz="UTC")
DATA_MAXIMA_VALIDA = pd.Timestamp("2100-01-01", tz="UTC")


def limpar_datas_invalidas(df: pd.DataFrame, colunas=COLUNAS_DE_DATA) -> pd.DataFrame:
    """
    Datas ilegíveis ou fora de 2000–2099 viram NULL, em vez de derrubar a carga.
    Cada ocorrência gera um WARNING com o prefixo TIMESTAMP_INVALIDO, para que o
    problema fique visível no log da task e, depois, como NULL no banco.
    """
    df = df.copy()
    for coluna in colunas:
        if coluna not in df.columns:
            continue
        original = df[coluna]
        convertida = pd.to_datetime(original, utc=True, errors="coerce")
        fora_da_faixa = (convertida < DATA_MINIMA_VALIDA) | (convertida >= DATA_MAXIMA_VALIDA)
        invalida = original.notna() & (convertida.isna() | fora_da_faixa)

        for indice in df.index[invalida]:
            valor = original.loc[[indice]]
            # Uma data absurda não pode ser formatada como data: mostra o número bruto.
            if pd.api.types.is_datetime64_any_dtype(valor):
                valor = valor.astype("int64")
            logger.warning(
                "TIMESTAMP_INVALIDO | coluna=%s | game_id=%s | valor_original=%s | gravado como NULL",
                coluna,
                df.at[indice, "game_id"] if "game_id" in df.columns else "?",
                valor.iloc[0],
            )

        df[coluna] = convertida.mask(invalida)
    return df


def _para_tabela_arrow(df: pd.DataFrame, schema: pa.Schema) -> pa.Table:
    colunas_de_data = [campo.name for campo in schema if pa.types.is_timestamp(campo.type)]
    return pa.Table.from_pandas(limpar_datas_invalidas(df, colunas_de_data), schema=schema, preserve_index=False)


def salvar_partidas(
    df: pd.DataFrame,
    mes_origem: str,
    schema: pa.Schema,
    plataforma: str,
    pasta_base: str | None = None,
    usuario: str = "",
) -> Path:
    """
    Grava em {pasta_base}/{plataforma}/{usuario}/AAAA/MM/games.parquet.
    Se o arquivo já existe, junta as partidas novas às antigas, sem duplicar game_id.
    Partida repetida fica com a versão recém-baixada: reprocessar um período
    atualiza o JSON guardado (ex.: campos que a extração passou a pedir).
    """
    if df.empty:
        logger.info("Nada a salvar para %s/%s.", plataforma, mes_origem)
        return Path()

    base = Path(pasta_base or os.getenv("BRONZE_BASE_PATH", "./data/bronze"))
    ano, mes = mes_origem.split("-")
    pasta_usuario = usuario.lower() if plataforma == "lichess" else usuario

    pasta = base / plataforma / pasta_usuario / ano / mes
    pasta.mkdir(parents=True, exist_ok=True)
    arquivo = pasta / "games.parquet"

    tabela = _para_tabela_arrow(df, schema)

    if arquivo.exists():
        try:
            existente = pq.read_table(str(arquivo))
            juntas = pa.concat_tables([existente, tabela]).to_pandas().drop_duplicates(subset=["game_id"], keep="last")
            tabela = _para_tabela_arrow(juntas, schema)
            logger.info("Append em %s (%d partidas únicas)", arquivo, len(juntas))
        except Exception as erro:
            # Arquivo antigo com schema diferente: é substituído pelas partidas novas.
            # As partidas antigas desse mês continuam em public.raw_*.
            logger.warning("Schema incompatível em %s (%s). Arquivo será sobrescrito.", arquivo, erro)
    else:
        logger.info("Criando %s (%d partidas)", arquivo, len(df))

    pq.write_table(tabela, str(arquivo), compression="snappy")
    return arquivo
