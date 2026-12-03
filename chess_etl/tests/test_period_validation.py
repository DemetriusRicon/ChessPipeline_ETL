from datetime import datetime

import pendulum
import pytest

from utils.validation import resolver_periodo


def test_periodo_manual_inclui_o_ultimo_dia_inteiro():
    inicio, fim = resolver_periodo({"data_inicio": "2024-01-01", "data_fim": "2024-01-31"}, datetime(2024, 2, 1))

    assert inicio == pendulum.datetime(2024, 1, 1)
    assert fim == pendulum.datetime(2024, 1, 31).end_of("day")


def test_periodo_agendado_sao_os_ultimos_sete_dias():
    inicio, fim = resolver_periodo({}, pendulum.datetime(2024, 1, 10, 4))

    assert fim == pendulum.datetime(2024, 1, 10, 4)
    assert inicio == pendulum.datetime(2024, 1, 3, 4)


def test_datas_invalidas():
    with pytest.raises(ValueError, match="Parâmetros de período inválidos"):
        resolver_periodo({"data_inicio": "data-invalida", "data_fim": "2024-01-31"}, datetime(2024, 2, 1))


def test_inicio_depois_do_fim():
    with pytest.raises(ValueError, match="data_inicio deve ser anterior ou igual a data_fim"):
        resolver_periodo({"data_inicio": "2024-01-31", "data_fim": "2024-01-01"}, datetime(2024, 2, 1))
