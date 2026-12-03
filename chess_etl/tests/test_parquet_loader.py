from datetime import datetime, timezone

import pandas as pd
import pytest

from loaders.parquet_loader import SCHEMA_CHESS_COM, salvar_partidas


def _partidas(ids, dia):
    momento = datetime(2025, 1, dia, tzinfo=timezone.utc)
    return pd.DataFrame({
        "game_id": ids,
        "raw_json": [f'{{"id": "{i}"}}' for i in ids],
        "end_time": [momento] * len(ids),
        "ingestion_ts": [momento] * len(ids),
        "source_month": ["2025-01"] * len(ids),
    })


@pytest.fixture
def pasta_base(tmp_path):
    return str(tmp_path / "bronze")


def test_grava_em_pasta_por_plataforma_usuario_e_mes(pasta_base):
    arquivo = salvar_partidas(_partidas(["1", "2"], 1), "2025-01", SCHEMA_CHESS_COM, "chess_com", pasta_base, "usuario")

    assert arquivo.as_posix().endswith("chess_com/usuario/2025/01/games.parquet")
    assert len(pd.read_parquet(arquivo)) == 2


def test_append_mantem_as_antigas_sem_duplicar(pasta_base):
    salvar_partidas(_partidas(["1", "2"], 1), "2025-01", SCHEMA_CHESS_COM, "chess_com", pasta_base, "usuario")
    arquivo = salvar_partidas(_partidas(["2", "3"], 2), "2025-01", SCHEMA_CHESS_COM, "chess_com", pasta_base, "usuario")

    assert sorted(pd.read_parquet(arquivo)["game_id"]) == ["1", "2", "3"]


def test_nada_a_gravar(pasta_base):
    assert str(salvar_partidas(pd.DataFrame(), "2025-01", SCHEMA_CHESS_COM, "chess_com", pasta_base, "usuario")) == "."


def test_partida_repetida_fica_com_a_versao_mais_recente(pasta_base):
    antiga = _partidas(["1"], 1)
    nova = _partidas(["1"], 2).assign(raw_json='{"id": "1", "opening": {"eco": "B10"}}')
    salvar_partidas(antiga, "2025-01", SCHEMA_CHESS_COM, "chess_com", pasta_base, "usuario")
    arquivo = salvar_partidas(nova, "2025-01", SCHEMA_CHESS_COM, "chess_com", pasta_base, "usuario")

    salvas = pd.read_parquet(arquivo)
    assert len(salvas) == 1
    assert "B10" in salvas["raw_json"].iloc[0]
