"""Cliente HTTP compartilhado pelas extrações do Chess.com e do Lichess."""

from __future__ import annotations

import logging
import os
from typing import Any

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

# A PubAPI do Chess.com exige um User-Agent que identifique o responsável pela coleta.
USER_AGENT_PADRAO = os.getenv(
    "CHESS_COM_USER_AGENT",
    "AntiGravity-ExportTool/1.0 (username: AntiGravityEng; contact: dev@antigravity.com)",
)


class ErroLimiteRequisicoes(Exception):
    """A API respondeu 429 (limite de requisições)."""


class ClienteHttp:
    def __init__(
        self,
        url_base: str = "",
        cabecalhos_extras: dict[str, str] | None = None,
        tempo_limite: float = 30.0,
    ) -> None:
        cabecalhos = {"Accept-Encoding": "gzip", "User-Agent": USER_AGENT_PADRAO}
        if cabecalhos_extras:
            cabecalhos.update(cabecalhos_extras)

        self._cliente = httpx.Client(
            base_url=url_base,
            headers=cabecalhos,
            http2=True,
            timeout=tempo_limite,
            follow_redirects=True,
        )

    # Falhas de rede são repetidas aqui. O 429 não: ele sobe para o retry
    # do Airflow, que espera minutos entre tentativas.
    @retry(
        retry=retry_if_exception_type(httpx.TransportError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        reraise=True,
    )
    def obter(self, url: str, parametros: dict[str, Any] | None = None) -> httpx.Response:
        logger.info("GET → %s", url)
        resposta = self._cliente.get(url, params=parametros)

        if resposta.status_code == 429:
            raise ErroLimiteRequisicoes(f"Limite de requisições atingido em {url}")
        if resposta.status_code == 410:
            raise Exception(f"Recurso removido permanentemente: {url}")

        resposta.raise_for_status()
        return resposta

    def abrir_stream(
        self,
        url: str,
        parametros: dict[str, Any] | None = None,
        cabecalhos_extras: dict[str, str] | None = None,
    ):
        logger.info("STREAM GET → %s", url)
        return self._cliente.stream("GET", url, params=parametros, headers=cabecalhos_extras or {})

    def fechar(self) -> None:
        self._cliente.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.fechar()
