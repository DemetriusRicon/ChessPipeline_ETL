import logging

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from loaders.parquet_loader import SCHEMA_LICHESS, limpar_datas_invalidas, salvar_partidas

# Valor real encontrado num parquet corrompido (vira o ano -239885).
MICROSSEGUNDOS_CORROMPIDOS = -7632192275170191922
MICROSSEGUNDOS_VALIDOS = 1783384353151189


def _tabela():
    return pa.table(
        {
            "game_id": ["ok", "ruim", "vazio"],
            "raw_json": ["{}", "{}", "{}"],
            "ingestion_ts": [MICROSSEGUNDOS_VALIDOS, MICROSSEGUNDOS_CORROMPIDOS, None],
        },
        schema=SCHEMA_LICHESS,
    )


def test_data_corrompida_vira_null_e_gera_aviso(caplog):
    with caplog.at_level(logging.WARNING):
        resultado = limpar_datas_invalidas(_tabela().to_pandas())

    assert resultado["ingestion_ts"].isna().tolist() == [False, True, True]
    assert len(caplog.records) == 1
    assert "game_id=ruim" in caplog.text
    assert str(MICROSSEGUNDOS_CORROMPIDOS) in caplog.text


def test_texto_que_nao_e_data_vira_null(caplog):
    with caplog.at_level(logging.WARNING):
        resultado = limpar_datas_invalidas(pd.DataFrame({"game_id": ["x"], "end_time": ["nao-e-data"]}))

    assert resultado["end_time"].isna().all()
    assert "nao-e-data" in caplog.text


def test_append_corrige_arquivo_existente_corrompido(tmp_path):
    pasta = tmp_path / "lichess" / "usuario" / "2026" / "06"
    pasta.mkdir(parents=True)
    pq.write_table(_tabela(), str(pasta / "games.parquet"))

    nova = pd.DataFrame({"game_id": ["nova"], "raw_json": ["{}"], "ingestion_ts": [pd.Timestamp("2026-07-01", tz="UTC")]})
    arquivo = salvar_partidas(nova, "2026-06", SCHEMA_LICHESS, "lichess", str(tmp_path), "usuario")

    salvas = pq.read_table(str(arquivo)).to_pandas().set_index("game_id")
    assert len(salvas) == 4
    assert pd.isna(salvas.at["ruim", "ingestion_ts"])
    assert salvas.at["ok", "ingestion_ts"].year == 2026
