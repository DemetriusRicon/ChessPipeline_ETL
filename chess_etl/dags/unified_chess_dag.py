"""
ETL diário de partidas de xadrez (Chess.com + Lichess).

    API ─→ parquet (data/bronze, arquivo de auditoria)
        ─→ public.raw_*                      (Postgres, banco Xadrez)
        ─→ dbt build: staging.stg_* → gold.* (projeto dbt_chess_postgres)
        ─→ Superset

As duas plataformas rodam em paralelo. O dbt só roda se as duas cargas
terminarem com sucesso, para a gold nunca ficar com uma plataforma desatualizada.
O projeto dbt_chess (DuckDB) é só para estudo e não faz parte desta DAG.
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.models.param import Param

sys.path.insert(0, "/opt/airflow/src")

from utils.validation import resolver_periodo  # noqa: E402

logger = logging.getLogger(__name__)

ID_CONEXAO_POSTGRES = "chess_postgres_default"
PASTA_PROJETO_DBT = "/opt/airflow/dbt_chess_postgres"

ARGUMENTOS_PADRAO = {
    "owner": "Demetrius Ricon",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


def _pasta_parquet() -> str:
    return Variable.get("bronze_base_path", default_var="/opt/airflow/data/bronze")


def _usuario_chess_com() -> str:
    return Variable.get("chess_com_username", default_var="demetriusricon")


def _usuario_lichess() -> str:
    return Variable.get("lichess_username", default_var="Demetrius01")


def _periodo(contexto) -> tuple[datetime, datetime]:
    inicio, fim = resolver_periodo(contexto["params"], contexto["data_interval_end"])
    logger.info("Janela de extração: %s → %s", inicio.to_iso8601_string(), fim.to_iso8601_string())
    return (
        datetime.fromtimestamp(inicio.timestamp(), tz=timezone.utc),
        datetime.fromtimestamp(fim.timestamp(), tz=timezone.utc),
    )


@dag(
    dag_id="Extracao_Chess_Unificado",
    description="ETL diário: Chess.com + Lichess → Postgres Xadrez (raw → staging → gold)",
    default_args=ARGUMENTOS_PADRAO,
    schedule_interval="0 4 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["chess", "etl", "postgres", "dbt"],
    params={
        "data_inicio": Param(None, type=["null", "string"], format="date",
                             description="Execução manual: primeiro dia (AAAA-MM-DD). Vazio = últimos 7 dias."),
        "data_fim": Param(None, type=["null", "string"], format="date",
                          description="Execução manual: último dia, incluído (AAAA-MM-DD). Vazio = últimos 7 dias."),
    },
)
def etl_chess_unificado():

    @task
    def extrair_chess_com(**contexto) -> list[str]:
        """Baixa os meses da janela e grava um parquet por mês com as partidas dentro da janela."""
        from extractors.chess_com_extractor import ExtratorChessCom
        from loaders.parquet_loader import SCHEMA_CHESS_COM, salvar_partidas

        usuario = _usuario_chess_com()
        inicio, fim = _periodo(contexto)
        primeiro_mes, ultimo_mes = inicio.strftime("%Y/%m"), fim.strftime("%Y/%m")

        arquivos_salvos: list[str] = []
        with ExtratorChessCom(usuario=usuario) as extrator:
            meses_na_janela = [
                url for url in extrator.listar_arquivos_mensais()
                if primeiro_mes <= "/".join(url.rstrip("/").split("/")[-2:]) <= ultimo_mes
            ]
            logger.info("Chess.com '%s': %d meses na janela.", usuario, len(meses_na_janela))

            for url in meses_na_janela:
                partidas = extrator.extrair_partidas_do_mes(url)
                if partidas.empty:
                    continue
                partidas = partidas[(partidas["end_time"] >= inicio) & (partidas["end_time"] <= fim)]
                if partidas.empty:
                    continue
                ano, mes = url.rstrip("/").split("/")[-2:]
                arquivo = salvar_partidas(partidas, f"{ano}-{mes}", SCHEMA_CHESS_COM, "chess_com", _pasta_parquet(), usuario)
                logger.info("  %s-%s: %d partidas → %s", ano, mes, len(partidas), arquivo)
                arquivos_salvos.append(str(arquivo))
        return arquivos_salvos

    @task
    def extrair_lichess(**contexto) -> list[str]:
        """Baixa as partidas da janela e grava um parquet por mês em que a partida foi jogada."""
        from extractors.lichess_extractor import ExtratorLichess, mes_da_partida
        from loaders.parquet_loader import SCHEMA_LICHESS, salvar_partidas

        usuario = _usuario_lichess()
        inicio, fim = _periodo(contexto)

        with ExtratorLichess(usuario=usuario) as extrator:
            partidas = extrator.extrair_partidas(
                desde_ms=int(inicio.timestamp() * 1000),
                ate_ms=int(fim.timestamp() * 1000),
            )
        if partidas.empty:
            logger.info("Lichess '%s': nenhuma partida na janela.", usuario)
            return []

        arquivos_salvos: list[str] = []
        for mes, partidas_do_mes in partidas.groupby(partidas["raw_json"].map(mes_da_partida)):
            arquivo = salvar_partidas(partidas_do_mes, mes, SCHEMA_LICHESS, "lichess", _pasta_parquet(), usuario)
            logger.info("  %s: %d partidas → %s", mes, len(partidas_do_mes), arquivo)
            arquivos_salvos.append(str(arquivo))
        return arquivos_salvos

    @task
    def carregar_raw(caminhos: list[str], tabela: str) -> int:
        from loaders.postgres_loader import carregar_parquets_no_postgres

        return carregar_parquets_no_postgres(caminhos, tabela)

    @task
    def executar_dbt() -> None:
        """Reconstrói staging e gold no Postgres e roda os testes do dbt."""
        conexao = BaseHook.get_connection(ID_CONEXAO_POSTGRES)
        ambiente = {
            **os.environ,
            "DBT_HOST": conexao.host or "localhost",
            "DBT_USER": conexao.login or "",
            "DBT_PASSWORD": conexao.password or "",
            "DBT_PORT": str(conexao.port or 5432),
            "DBT_DBNAME": conexao.schema or "Xadrez",
        }
        variaveis_dbt = {
            "usuario_chess_com": _usuario_chess_com().lower(),
            "usuario_lichess": _usuario_lichess().lower(),
        }
        resultado = subprocess.run(
            [
                "dbt", "build",
                "--project-dir", PASTA_PROJETO_DBT,
                "--profiles-dir", PASTA_PROJETO_DBT,
                "--vars", json.dumps(variaveis_dbt),
            ],
            capture_output=True,
            text=True,
            env=ambiente,
        )
        logger.info("dbt stdout:\n%s", resultado.stdout)
        if resultado.returncode != 0:
            logger.error("dbt stderr:\n%s", resultado.stderr)
            raise RuntimeError(f"dbt build falhou (código {resultado.returncode})")

    carga_chess_com = carregar_raw.override(task_id="carregar_raw_chess_com")(
        extrair_chess_com(), "raw_chess_com_games"
    )
    carga_lichess = carregar_raw.override(task_id="carregar_raw_lichess")(
        extrair_lichess(), "raw_lichess_games"
    )
    [carga_chess_com, carga_lichess] >> executar_dbt()


etl_chess_unificado()
