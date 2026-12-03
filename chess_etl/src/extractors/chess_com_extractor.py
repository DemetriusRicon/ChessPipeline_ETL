"""Extração de partidas da PubAPI do Chess.com, que publica um arquivo por mês."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

import pandas as pd

from utils.http_client import ClienteHttp
from utils.rate_limiter import limitador_chess_com

logger = logging.getLogger(__name__)

URL_BASE_CHESS_COM = "https://api.chess.com"


def _normalizar_partida(partida: dict, mes_origem: str) -> dict:
    # O JSON da API é guardado inteiro; os campos são extraídos depois, no dbt.
    # end_time vem em SEGUNDOS desde 1970.
    return {
        "game_id": partida.get("url", "").split("/")[-1],
        "raw_json": json.dumps(partida),
        "end_time": datetime.fromtimestamp(partida["end_time"], tz=timezone.utc) if partida.get("end_time") else None,
        "ingestion_ts": datetime.now(tz=timezone.utc),
        "source_month": mes_origem,
    }


class ExtratorChessCom:
    def __init__(self, usuario: str = "demetriusricon") -> None:
        self.usuario = usuario.lower()
        self._cliente = ClienteHttp(url_base=URL_BASE_CHESS_COM)

    def listar_arquivos_mensais(self) -> list[str]:
        """URLs dos meses com partidas. Ex.: .../games/2025/01"""
        with limitador_chess_com.aguardar_vez():
            resposta = self._cliente.obter(f"/pub/player/{self.usuario}/games/archives")

        arquivos: list[str] = resposta.json().get("archives", [])
        logger.info("Encontrados %d arquivos mensais para '%s'.", len(arquivos), self.usuario)
        return arquivos

    def extrair_partidas_do_mes(self, url_arquivo: str) -> pd.DataFrame:
        ano, mes = url_arquivo.rstrip("/").split("/")[-2:]
        mes_origem = f"{ano}-{mes}"

        with limitador_chess_com.aguardar_vez():
            resposta = self._cliente.obter(url_arquivo)

        partidas: list[dict] = resposta.json().get("games", [])
        logger.info("  → %d partidas em %s", len(partidas), mes_origem)
        if not partidas:
            return pd.DataFrame()

        return pd.DataFrame([_normalizar_partida(p, mes_origem) for p in partidas])

    def fechar(self) -> None:
        self._cliente.fechar()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.fechar()
