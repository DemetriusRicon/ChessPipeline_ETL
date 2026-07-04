"""
Extractor para a Lichess.org API.

Estratégia de token (em ordem de prioridade):
  1. Airflow Variable 'lichess_api_token'  (produção)
  2. Variável de ambiente LICHESS_API_TOKEN  (desenvolvimento local)

Fluxo de extração:
  - Streaming ND-JSON linha a linha (sem buffer total em memória)
  - Rate limit serial: 1 req/vez, backoff de 60s em 429
  - Suporte a filtros: max, since, until, perfType, color
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Generator

import pandas as pd

from utils.http_client import ChessHttpClient, RateLimitError
from utils.rate_limiter import lichess_limiter

logger = logging.getLogger(__name__)

LICHESS_BASE = "https://lichess.org"

def _resolve_lichess_token() -> str:
    """
    Resolve o token Lichess a partir da Airflow Variable 'lichess_api_token'.
    Caso falhe ou não esteja disponível, tenta ler a variável de ambiente LICHESS_API_TOKEN.
    """
    # Camada 1 — Airflow Variable (produção)
    try:
        from airflow.models import Variable
        token = Variable.get("lichess_api_token", default_var=None)
        if token:
            logger.info("Token Lichess carregado via Airflow Variable.")
            return token
    except ImportError:
        pass  # Airflow não disponível fora do container
    except Exception as exc:
        logger.warning("Falha ao ler Airflow Variable: %s", exc)

    # Camada 2 — Variável de ambiente
    env_token = os.getenv("LICHESS_API_TOKEN", "").strip()
    if env_token:
        logger.info("Token Lichess carregado via variável de ambiente.")
        return env_token

    raise ValueError(
        "Token Lichess não configurado. "
        "Defina a Airflow Variable 'lichess_api_token' ou a variável de ambiente 'LICHESS_API_TOKEN'."
    )


def _normalize_game(raw: dict) -> dict:
    """
    Prepara o objeto de partida Lichess (ND-JSON) para o schema Bronze salvando o payload bruto.
    """
    return {
        "game_id": raw.get("id"),
        "raw_json": json.dumps(raw),
        "ingestion_ts": datetime.now(tz=timezone.utc),
    }


class LichessExtractor:
    """
    Extrator de partidas da Lichess.org via streaming ND-JSON.

    O token é resolvido automaticamente:
      - Em produção (Airflow): via Variable 'lichess_api_token'
      - Em desenvolvimento: via env LICHESS_API_TOKEN

    Exemplo de uso:
        extractor = LichessExtractor(username="Demetrius01")
        df = extractor.extract_games(max_games=500)
    """

    def __init__(self, username: str = "Demetrius01") -> None:
        self.username = username
        self._token = _resolve_lichess_token()

        auth_header = {"Authorization": f"Bearer {self._token}"}

        self._client = ChessHttpClient(
            base_url=LICHESS_BASE,
            extra_headers=auth_header,
        )

    # ── Stream de partidas ────────────────────────────────────────────────────
    def _stream_games(
        self,
        params: dict | None = None,
    ) -> Generator[dict, None, None]:
        """
        Lê o stream ND-JSON linha a linha, sem buffer total em memória.
        Cada linha é um objeto JSON representando uma partida.
        """
        url = f"/api/games/user/{self.username}"
        headers = {"Accept": "application/x-ndjson"}

        with lichess_limiter.acquire():
            with self._client.stream_get(url, params=params, extra_headers=headers) as response:
                if response.status_code == 429:
                    logger.warning("429 Rate Limit Lichess — falha na extração.")
                    raise RateLimitError("Rate limit Lichess")

                response.raise_for_status()

                for line in response.iter_lines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError as exc:
                        logger.warning("Linha ND-JSON inválida ignorada: %s | %s", line[:100], exc)

    def extract_games(
        self,
        max_games: int = 0,
        since_ms: int | None = None,
        until_ms: int | None = None,
        perf_type: str | None = None,
        color: str | None = None,
    ) -> pd.DataFrame:
        """
        Extrai partidas do usuário via stream ND-JSON e retorna DataFrame Bronze com JSON bruto.

        Args:
            max_games: Limite de partidas (0 = sem limite).
            since_ms: Timestamp inicial em milissegundos.
            until_ms: Timestamp final em milissegundos.
            perf_type: Filtro por categoria (bullet, blitz, rapid, classical).
            color: Filtro por cor ('white' | 'black').
        """


        params: dict = {"moves": "true", "clocks": "false", "opening": "false"}
        if max_games > 0:
            params["max"] = max_games
        if since_ms:
            params["since"] = since_ms
        if until_ms:
            params["until"] = until_ms
        if perf_type:
            params["perfType"] = perf_type
        if color:
            params["color"] = color

        records = []
        count = 0
        for raw_game in self._stream_games(params=params):
            records.append(_normalize_game(raw_game))
            count += 1
            if count % 100 == 0:
                logger.info("  → %d partidas processadas (streaming)...", count)

        logger.info("Stream concluído: %d partidas extraídas de '%s'.", count, self.username)

        if not records:
            return pd.DataFrame()

        df = pd.DataFrame(records)
        return df

    def close(self) -> None:
        self._client.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
