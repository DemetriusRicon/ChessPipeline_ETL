from typing import Dict, Tuple

import pendulum

DIAS_JANELA_PADRAO = 7


def resolver_periodo(
    parametros: Dict,
    fim_referencia: pendulum.DateTime,
    dias_janela: int = DIAS_JANELA_PADRAO,
) -> Tuple[pendulum.DateTime, pendulum.DateTime]:
    """
    Execução manual (data_inicio e data_fim informadas): do início do primeiro
    dia até o fim do último dia.

    Execução agendada: os últimos `dias_janela` dias até `fim_referencia`.
    A janela se sobrepõe à da execução anterior de propósito: a carga é
    idempotente e a sobreposição cobre falhas pontuais.
    """
    texto_inicio = parametros.get("data_inicio")
    texto_fim = parametros.get("data_fim")

    if texto_inicio and texto_fim:
        try:
            inicio = pendulum.parse(texto_inicio).start_of("day")
            fim = pendulum.parse(texto_fim).end_of("day")
        except Exception as erro:
            raise ValueError(f"Parâmetros de período inválidos: {erro}")
    else:
        fim = pendulum.instance(fim_referencia)
        inicio = fim.subtract(days=dias_janela)

    if inicio > fim:
        raise ValueError("data_inicio deve ser anterior ou igual a data_fim")

    return inicio, fim
