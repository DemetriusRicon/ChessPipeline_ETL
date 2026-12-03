import json
from unittest.mock import MagicMock, patch

import pytest

from extractors.chess_com_extractor import ExtratorChessCom, _normalizar_partida

ARQUIVOS_MENSAIS = {
    "archives": [
        "https://api.chess.com/pub/player/demetriusricon/games/2025/01",
        "https://api.chess.com/pub/player/demetriusricon/games/2025/02",
    ]
}

PARTIDAS_DO_MES = {
    "games": [
        {
            "url": "https://www.chess.com/game/live/111",
            "pgn": "[Event \"Live Chess\"]\n1. e4 e5",
            "time_control": "180+2",
            "end_time": 1736284800,
            "rated": True,
            "time_class": "blitz",
            "rules": "chess",
            "white": {"username": "demetriusricon", "rating": 1200, "result": "win"},
            "black": {"username": "opponent1", "rating": 1180, "result": "loss"},
        },
        {
            "url": "https://www.chess.com/game/live/222",
            "pgn": "[Event \"Live Chess\"]\n1. d4 d5",
            "time_control": "60",
            "end_time": 1736288400,
            "rated": True,
            "time_class": "bullet",
            "rules": "chess",
            "white": {"username": "opponent2", "rating": 1300, "result": "win"},
            "black": {"username": "demetriusricon", "rating": 1205, "result": "loss"},
        },
    ]
}


def _resposta(dados: dict):
    resposta = MagicMock()
    resposta.json.return_value = dados
    return resposta


@pytest.fixture
def extrator():
    extrator = ExtratorChessCom(usuario="demetriusricon")
    extrator._cliente = MagicMock()
    with patch("extractors.chess_com_extractor.limitador_chess_com"):
        yield extrator


class TestNormalizarPartida:
    def test_guarda_o_json_inteiro_e_o_mes(self):
        resultado = _normalizar_partida(PARTIDAS_DO_MES["games"][0], "2025-01")

        assert resultado["game_id"] == "111"
        assert resultado["source_month"] == "2025-01"
        assert json.loads(resultado["raw_json"]) == PARTIDAS_DO_MES["games"][0]

    def test_end_time_em_segundos(self):
        resultado = _normalizar_partida(PARTIDAS_DO_MES["games"][0], "2025-01")
        assert resultado["end_time"].isoformat() == "2025-01-07T21:20:00+00:00"

    def test_sem_end_time(self):
        resultado = _normalizar_partida({**PARTIDAS_DO_MES["games"][0], "end_time": None}, "2025-01")
        assert resultado["end_time"] is None


class TestExtratorChessCom:
    def test_lista_arquivos_mensais(self, extrator):
        extrator._cliente.obter.return_value = _resposta(ARQUIVOS_MENSAIS)

        arquivos = extrator.listar_arquivos_mensais()

        assert [a[-7:] for a in arquivos] == ["2025/01", "2025/02"]

    def test_extrai_partidas_do_mes(self, extrator):
        extrator._cliente.obter.return_value = _resposta(PARTIDAS_DO_MES)

        partidas = extrator.extrair_partidas_do_mes(ARQUIVOS_MENSAIS["archives"][0])

        assert list(partidas["game_id"]) == ["111", "222"]
        assert set(partidas["source_month"]) == {"2025-01"}

    def test_mes_sem_partidas(self, extrator):
        extrator._cliente.obter.return_value = _resposta({"games": []})
        assert extrator.extrair_partidas_do_mes(ARQUIVOS_MENSAIS["archives"][0]).empty
