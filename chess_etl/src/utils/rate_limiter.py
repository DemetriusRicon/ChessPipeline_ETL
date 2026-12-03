"""Espaçamento mínimo entre requisições a cada API, para respeitar os limites de uso."""

from __future__ import annotations

import logging
import threading
import time
from contextlib import contextmanager

logger = logging.getLogger(__name__)


class LimitadorSerial:
    def __init__(self, intervalo_minimo: float, nome: str) -> None:
        self._trava = threading.Lock()
        self._ultima_requisicao = 0.0
        self._intervalo_minimo = intervalo_minimo
        self._nome = nome

    @contextmanager
    def aguardar_vez(self):
        with self._trava:
            espera = self._intervalo_minimo - (time.monotonic() - self._ultima_requisicao)
            if espera > 0:
                logger.debug("[Limitador:%s] aguardando %.2fs", self._nome, espera)
                time.sleep(espera)
            self._ultima_requisicao = time.monotonic()
            yield


limitador_chess_com = LimitadorSerial(intervalo_minimo=0.5, nome="chess_com")
limitador_lichess = LimitadorSerial(intervalo_minimo=1.0, nome="lichess")
