from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.pool import StaticPool

from loaders.postgres_loader import carregar_parquets_no_postgres


@pytest.fixture
def banco():
    """SQLite em memória com um schema 'public' anexado, compartilhado entre conexões."""
    motor = create_engine("sqlite://", poolclass=StaticPool)

    @event.listens_for(motor, "connect")
    def _anexar_public(conexao_dbapi, _):
        conexao_dbapi.execute("ATTACH DATABASE ':memory:' AS public")

    with motor.begin() as conexao:
        conexao.execute(text("CREATE TABLE public.raw_teste (game_id TEXT PRIMARY KEY, valor INTEGER)"))

    conexao_airflow = MagicMock()
    conexao_airflow.get_uri.return_value = "sqlite://"
    with patch("loaders.postgres_loader.BaseHook") as hook, \
         patch("loaders.postgres_loader.create_engine", return_value=motor):
        hook.get_connection.return_value = conexao_airflow
        yield motor


def _parquet(tmp_path, nome, linhas):
    caminho = str(tmp_path / nome)
    pd.DataFrame(linhas).to_parquet(caminho)
    return caminho


def _linhas(motor):
    with motor.connect() as conexao:
        return dict(conexao.execute(text("SELECT game_id, valor FROM public.raw_teste")).fetchall())


def test_recarga_substitui_em_vez_de_duplicar(banco, tmp_path):
    primeiro = _parquet(tmp_path, "a.parquet", {"game_id": ["1", "2"], "valor": [10, 20]})
    segundo = _parquet(tmp_path, "b.parquet", {"game_id": ["2", "3"], "valor": [99, 30]})

    assert carregar_parquets_no_postgres([primeiro], "raw_teste") == 2
    assert carregar_parquets_no_postgres([segundo], "raw_teste") == 2

    assert _linhas(banco) == {"1": 10, "2": 99, "3": 30}


def test_duplicata_no_mesmo_arquivo_fica_a_ultima(banco, tmp_path):
    caminho = _parquet(tmp_path, "d.parquet", {"game_id": ["1", "1"], "valor": [1, 2]})

    assert carregar_parquets_no_postgres([caminho], "raw_teste") == 1
    assert _linhas(banco) == {"1": 2}


@pytest.mark.usefixtures("banco")
def test_sem_arquivos_nao_carrega_nada():
    assert carregar_parquets_no_postgres([], "raw_teste") == 0


def test_erro_na_insercao_desfaz_a_transacao(banco, tmp_path):
    caminho = _parquet(tmp_path, "e.parquet", {"game_id": ["1"], "valor": [1]})
    with patch("pandas.DataFrame.to_sql", side_effect=Exception("Erro de schema")):
        with pytest.raises(Exception, match="Erro de schema"):
            carregar_parquets_no_postgres([caminho], "raw_teste")
    assert _linhas(banco) == {}
