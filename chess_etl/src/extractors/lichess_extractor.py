"""Extração de partidas do Lichess, que entrega uma partida por linha (ND-JSON)."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Iterator

import pandas as pd

from utils.http_client import ClienteHttp, ErroLimiteRequisicoes
from utils.rate_limiter import limitador_lichess

logger = logging.getLogger(__name__)

URL_BASE_LICHESS = "https://lichess.org"

# Valor de exemplo gravado por versões antigas do airflow-init. Não é um token real.
TOKENS_DE_EXEMPLO = {"MOCK_LICHESS_TOKEN_REPLACE_ME"}


def _token_valido(token: str | None) -> bool:
    return bool(token and token.strip() and token.strip() not in TOKENS_DE_EXEMPLO)


def _resolver_token_lichess() -> str:
    """Ordem: Airflow Variable 'lichess_api_token' e depois a variável de ambiente LICHESS_API_TOKEN."""
    try:
        from airflow.models import Variable

        token = Variable.get("lichess_api_token", default_var=None)
        if token and not _token_valido(token):
            logger.warning("Airflow Variable 'lichess_api_token' contém um valor de exemplo — ignorada.")
        elif token:
            logger.info("Token Lichess carregado via Airflow Variable.")
            return token
    except ImportError:
        pass
    except Exception as erro:
        logger.warning("Falha ao ler Airflow Variable: %s", erro)

    token_ambiente = os.getenv("LICHESS_API_TOKEN", "").strip()
    if _token_valido(token_ambiente):
        logger.info("Token Lichess carregado via variável de ambiente.")
        return token_ambiente

    raise ValueError(
        "Token Lichess não configurado. "
        "Defina a Airflow Variable 'lichess_api_token' ou a variável de ambiente 'LICHESS_API_TOKEN'."
    )


def _normalizar_partida(partida: dict) -> dict:
    # O JSON da API é guardado inteiro; os campos são extraídos depois, no dbt.
    return {
        "game_id": partida.get("id"),
        "raw_json": json.dumps(partida),
        "ingestion_ts": datetime.now(tz=timezone.utc),
    }


def mes_da_partida(json_bruto: str) -> str:
    """Mês (AAAA-MM, UTC) de início da partida. createdAt vem em MILISSEGUNDOS."""
    criada_em_ms = json.loads(json_bruto).get("createdAt")
    momento = (
        datetime.fromtimestamp(criada_em_ms / 1000, tz=timezone.utc)
        if criada_em_ms
        else datetime.now(tz=timezone.utc)
    )
    return momento.strftime("%Y-%m")


class ExtratorLichess:
    def __init__(self, usuario: str = "Demetrius01") -> None:
        self.usuario = usuario
        self._token = _resolver_token_lichess()
        self._cliente = ClienteHttp(
            url_base=URL_BASE_LICHESS,
            cabecalhos_extras={"Authorization": f"Bearer {self._token}"},
        )

    def _ler_stream_de_partidas(self, parametros: dict) -> Iterator[dict]:
        # Lê linha a linha: o histórico inteiro não precisa caber na memória.
        with limitador_lichess.aguardar_vez():
            with self._cliente.abrir_stream(
                f"/api/games/user/{self.usuario}",
                parametros=parametros,
                cabecalhos_extras={"Accept": "application/x-ndjson"},
            ) as resposta:
                if resposta.status_code == 429:
                    raise ErroLimiteRequisicoes("Limite de requisições do Lichess atingido")
                resposta.raise_for_status()

                for linha in resposta.iter_lines():
                    linha = linha.strip()
                    if not linha:
                        continue
                    try:
                        yield json.loads(linha)
                    except json.JSONDecodeError as erro:
                        logger.warning("Linha ND-JSON inválida ignorada: %s | %s", linha[:100], erro)

    def extrair_partidas(self, desde_ms: int | None = None, ate_ms: int | None = None) -> pd.DataFrame:
        """Partidas entre desde_ms e ate_ms (milissegundos desde 1970)."""
        # opening=true: o Lichess identifica a abertura (código ECO e nome) de cada partida.
        parametros: dict = {"moves": "true", "clocks": "false", "opening": "true"}
        if desde_ms:
            parametros["since"] = desde_ms
        if ate_ms:
            parametros["until"] = ate_ms

        registros = []
        for partida in self._ler_stream_de_partidas(parametros):
            registros.append(_normalizar_partida(partida))
            if len(registros) % 100 == 0:
                logger.info("  → %d partidas lidas...", len(registros))

        logger.info("Stream concluído: %d partidas de '%s'.", len(registros), self.usuario)
        return pd.DataFrame(registros)

    def fechar(self) -> None:
        self._cliente.fechar()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.fechar()
