import json
import sys
from unittest.mock import MagicMock, patch

import pytest

from extractors.lichess_extractor import (
    ExtratorLichess,
    _normalizar_partida,
    _resolver_token_lichess,
    mes_da_partida,
)

modelos_airflow = MagicMock()
variable_falsa = modelos_airflow.Variable


@pytest.fixture(autouse=True)
def airflow_falso():
    """Simula airflow.models.Variable só durante cada teste deste arquivo."""
    with patch.dict(sys.modules, {"airflow": MagicMock(models=modelos_airflow), "airflow.models": modelos_airflow}):
        yield


def _token(variable, ambiente):
    variable_falsa.get.return_value = variable
    with patch.dict("os.environ", {"LICHESS_API_TOKEN": ambiente}):
        return _resolver_token_lichess()


class TestMesDaPartida:
    def test_ultimo_minuto_do_mes_em_utc(self):
        # 2025-11-30 23:30 UTC
        assert mes_da_partida(json.dumps({"createdAt": 1764545400000})) == "2025-11"

    def test_virada_do_mes(self):
        # 2025-12-01 00:00 UTC
        assert mes_da_partida(json.dumps({"createdAt": 1764547200000})) == "2025-12"


class TestResolverToken:
    def test_variable_tem_prioridade(self):
        assert _token("token_variable", "token_ambiente") == "token_variable"

    def test_usa_variavel_de_ambiente_sem_variable(self):
        assert _token(None, "token_ambiente") == "token_ambiente"

    def test_ignora_valor_de_exemplo(self):
        with pytest.raises(ValueError, match="Token Lichess não configurado"):
            _token("MOCK_LICHESS_TOKEN_REPLACE_ME", "")

    def test_erro_sem_token(self):
        with pytest.raises(ValueError, match="Token Lichess não configurado"):
            _token(None, "")


def test_normalizar_partida_guarda_o_json_inteiro():
    partida = {"id": "abcd1234", "speed": "blitz", "createdAt": 1710000000000}
    resultado = _normalizar_partida(partida)

    assert resultado["game_id"] == "abcd1234"
    assert json.loads(resultado["raw_json"]) == partida
    assert resultado["ingestion_ts"].tzinfo is not None


@patch("extractors.lichess_extractor._resolver_token_lichess", return_value="token_falso")
def test_extrair_partidas_le_o_stream(_):
    extrator = ExtratorLichess(usuario="Demetrius01")
    assert extrator._cliente._cliente.headers["Authorization"] == "Bearer token_falso"

    resposta = MagicMock(status_code=200)
    resposta.iter_lines.return_value = ['{"id": "p1", "rated": true}', "", "linha quebrada", '{"id": "p2"}']

    with patch.object(extrator._cliente, "abrir_stream") as abrir_stream:
        abrir_stream.return_value.__enter__.return_value = resposta
        partidas = extrator.extrair_partidas(desde_ms=1, ate_ms=2)

    assert list(partidas["game_id"]) == ["p1", "p2"]
    parametros = abrir_stream.call_args.kwargs["parametros"]
    assert parametros["since"] == 1
    assert parametros["opening"] == "true"
