"""Unified Chess ETL DAG – extracts games from Chess.com and Lichess to Bronze layer in parallel."""

from __future__ import annotations
import json
import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.models.param import Param
from airflow.hooks.base import BaseHook

# Ensure source directory is in python path before importing local modules
sys.path.insert(0, "/opt/airflow/src")

from utils.validation import resolve_period

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "Demetrius Ricon",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


def _run_dbt_command(select_model: str, start_dt, end_dt, dbt_project_dir: str = "/opt/airflow/dbt_chess") -> None:
    """Helper unificado para executar dbt run para modelos bronze."""
    conn = BaseHook.get_connection("localhost")
    env = os.environ.copy()
    env["DBT_HOST"] = conn.host or "localhost"
    env["DBT_USER"] = conn.login or ""
    env["DBT_PASSWORD"] = conn.password or ""
    env["DBT_PORT"] = str(conn.port or 5432)
    env["DBT_DBNAME"] = conn.schema or "Xadrez"

    dbt_vars = {
        "start_date": start_dt.format("YYYY-MM-DD"),
        "end_date": end_dt.format("YYYY-MM-DD")
    }

    logger.info("Executando dbt run (selecionando %s)...", select_model)
    result = subprocess.run(
        [
            "dbt",
            "run",
            "--select",
            select_model,
            "--project-dir",
            dbt_project_dir,
            "--profiles-dir",
            dbt_project_dir,
            "--vars",
            json.dumps(dbt_vars)
        ],
        capture_output=True,
        text=True,
        env=env,
    )
    logger.info("dbt stdout:\n%s", result.stdout)
    if result.returncode != 0:
        logger.error("dbt stderr:\n%s", result.stderr)
        raise RuntimeError(f"dbt run falhou para {select_model} (exit code {result.returncode})")
    logger.info("dbt run para %s concluído com sucesso.", select_model)


@dag(
    dag_id="Extracao_Chess_Unificado",
    description="ETL Unificado: Chess.com e Lichess",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 4 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["chess", "etl", "bronze", "unified"],
    params={
        "start_date": Param(None, type=["null", "string"], format="date", description="Start Date (YYYY-MM-DD) for manual runs. Default is last week."),
        "end_date": Param(None, type=["null", "string"], format="date", description="End Date (YYYY-MM-DD) for manual runs. Default is last week."),
    },
)
def unified_chess_etl_dag():

    # ==========================================
    # Chess.com Pipeline Tasks
    # ==========================================

    @task(task_id="get_chess_com_archives")
    def get_chess_com_archives(**context) -> list[str]:
        """Retorna lista de archive URLs filtrada pelo período de execução para o Chess.com."""
        from extractors.chess_com_extractor import ChessComExtractor

        username = context["ti"].xcom_pull(key="chess_com_username") or Variable.get(
            "chess_com_username", default_var="demetriusricon"
        )

        start_dt, end_dt = resolve_period(context.get("params", {}), context["logical_date"])

        with ChessComExtractor(username=username) as extractor:
            archives = extractor.get_archives()

        if not archives:
            logger.warning("Nenhum arquivo mensal encontrado para '%s'.", username)
            return []

        # Filtra pelo mês
        start_month = start_dt.format("YYYY/MM")
        end_month = end_dt.format("YYYY/MM")

        filtered_archives = []
        for archive_url in archives:
            parts = archive_url.rstrip("/").split("/")
            if len(parts) >= 2:
                arch_month = f"{parts[-2]}/{parts[-1]}"
                if start_month <= arch_month <= end_month:
                    filtered_archives.append(archive_url)

        logger.info("Período: %s a %s. %d archives selecionados para extração do Chess.com.", 
                    start_month, end_month, len(filtered_archives))
        context["ti"].xcom_push(key="archives", value=filtered_archives)
        return filtered_archives

    @task(task_id="extract_and_save_chess_com")
    def extract_and_save_chess_com(archives: list[str], **context) -> list[str]:
        """Extrai partidas do Chess.com e salva em Parquet na Bronze Layer, filtrando pelo período exato."""
        from extractors.chess_com_extractor import ChessComExtractor
        from loaders.parquet_loader import save_games, CHESS_COM_SCHEMA

        username = context["ti"].xcom_pull(key="chess_com_username") or "demetriusricon"

        if not archives:
            logger.warning("Nenhum archive Chess.com para processar.")
            return []

        # Resolve o mesmo período exato de extração (UTC)
        start_dt, end_dt = resolve_period(context.get("params", {}), context["logical_date"])
        start_utc = datetime.fromtimestamp(start_dt.timestamp(), tz=timezone.utc)
        end_utc = datetime.fromtimestamp(end_dt.timestamp(), tz=timezone.utc)

        bronze_path = Variable.get("bronze_base_path", default_var="/opt/airflow/data/bronze")
        saved_paths = []

        with ChessComExtractor(username=username) as extractor:
            for archive_url in archives:
                df = extractor.extract_monthly_games(archive_url)
                if df.empty:
                    continue

                # Filtragem para garantir que apenas partidas do período exato sejam salvas
                df = df[(df["end_time"] >= start_utc) & (df["end_time"] <= end_utc)]
                if df.empty:
                    continue

                parts = archive_url.rstrip("/").split("/")
                source_month = f"{parts[-2]}-{parts[-1]}"

                out_path = save_games(
                    df=df,
                    source_month=source_month,
                    schema=CHESS_COM_SCHEMA,
                    subdir="chess_com",
                    base_path=bronze_path,
                    username=username,
                )
                if out_path:
                    saved_paths.append(str(out_path))

        logger.info("Chess.com: %d arquivos Parquet salvos/atualizados.", len(saved_paths))
        context["ti"].xcom_push(key="saved_parquet_paths", value=saved_paths)
        return saved_paths

    @task(task_id="run_dbt_bronze_chess_com")
    def run_dbt_chess_com(**context) -> None:
        """Executa dbt run para os modelos Bronze do Chess.com."""
        start_dt, end_dt = resolve_period(context.get("params", {}), context["logical_date"])
        _run_dbt_command("bronze.stg_chess_com_games", start_dt, end_dt)

    @task(task_id="load_chess_com_to_postgres")
    def load_chess_com_to_postgres(saved_paths: list[str]) -> None:
        """Carrega os arquivos parquet salvos para o PostgreSQL (camada RAW)."""
        from loaders.postgres_loader import load_parquet_to_postgres
        load_parquet_to_postgres(saved_paths, "raw_chess_com_games")

    @task(task_id="run_dbt_bronze_chess_com_postgres")
    def run_dbt_chess_com_postgres(**context) -> None:
        """Executa dbt run para os modelos Bronze do Chess.com no Postgres."""
        start_dt, end_dt = resolve_period(context.get("params", {}), context["logical_date"])
        _run_dbt_command("bronze.stg_chess_com_games", start_dt, end_dt, dbt_project_dir="/opt/airflow/dbt_chess_postgres")

    # ==========================================
    # Lichess Pipeline Tasks
    # ==========================================

    @task(task_id="validate_lichess_token")
    def validate_lichess_token() -> None:
        """Valida se o token do Lichess está configurado nas variáveis do Airflow."""
        token = Variable.get("lichess_api_token", default_var=None)
        if not token:
            raise ValueError("Lichess API token não configurado nas variáveis do Airflow.")
        logger.info("Token Lichess validado com sucesso.")

    @task(task_id="extract_stream_lichess")
    def extract_stream_lichess(**context) -> int:
        """Extrai partidas do Lichess para um período exato e salva em Parquet."""
        from extractors.lichess_extractor import LichessExtractor
        from loaders.parquet_loader import save_games, LICHESS_SCHEMA

        username = Variable.get("lichess_username", default_var="Demetrius01")
        bronze_path = Variable.get("bronze_base_path", default_var="/opt/airflow/data/bronze")

        start_dt, end_dt = resolve_period(context.get("params", {}), context["logical_date"])

        if start_dt > end_dt:
            raise ValueError("start_date must be before or equal to end_date")

        since_ms = int(start_dt.timestamp() * 1000)
        until_ms = int(end_dt.timestamp() * 1000)
        source_month = start_dt.strftime("%Y-%m")

        logger.info(
            "Extracting Lichess games for user '%s' | Period: %s → %s",
            username,
            start_dt.to_iso8601_string(),
            end_dt.to_iso8601_string(),
        )
        with LichessExtractor(username=username) as extractor:
            df = extractor.extract_games(since_ms=since_ms, until_ms=until_ms)
        if df.empty:
            logger.info("No games found in the specified period.")
            return 0
        out_path = save_games(
            df=df,
            source_month=source_month,
            schema=LICHESS_SCHEMA,
            subdir="lichess",
            base_path=bronze_path,
            username=username,
        )
        count = len(df)
        logger.info("%d Lichess games saved to %s", count, out_path)
        context["ti"].xcom_push(key="games_count", value=count)
        context["ti"].xcom_push(key="source_month", value=source_month)
        context["ti"].xcom_push(key="saved_parquet_paths", value=[str(out_path)])
        return count

    @task(task_id="run_dbt_bronze_lichess")
    def run_dbt_lichess(games_count: int, **context) -> None:
        """Executa dbt run para os modelos Bronze do Lichess."""
        if games_count == 0:
            logger.info("Sem partidas novas — pulando dbt run.")
            return

        start_dt, end_dt = resolve_period(context.get("params", {}), context["logical_date"])
        _run_dbt_command("bronze.stg_lichess_games", start_dt, end_dt)

    @task(task_id="load_lichess_to_postgres")
    def load_lichess_to_postgres(games_count: int, **context) -> None:
        """Carrega os arquivos parquet do Lichess para o PostgreSQL (camada RAW)."""
        if games_count == 0:
            logger.info("Sem partidas novas — pulando inserção no Postgres.")
            return
        
        saved_paths = context["ti"].xcom_pull(task_ids="extract_stream_lichess", key="saved_parquet_paths")
        if not saved_paths:
            return
            
        from loaders.postgres_loader import load_parquet_to_postgres
        load_parquet_to_postgres(saved_paths, "raw_lichess_games")

    @task(task_id="run_dbt_bronze_lichess_postgres")
    def run_dbt_lichess_postgres(**context) -> None:
        """Executa dbt run para os modelos Bronze do Lichess no Postgres."""
        ti = context["ti"]
        games_count = ti.xcom_pull(task_ids="extract_stream_lichess", key="games_count")
        if games_count is None or games_count == 0:
            logger.info("Sem partidas novas — pulando dbt run.")
            return

        start_dt, end_dt = resolve_period(context.get("params", {}), context["logical_date"])
        _run_dbt_command("bronze.stg_lichess_games", start_dt, end_dt, dbt_project_dir="/opt/airflow/dbt_chess_postgres")


    # Chess.com pipeline flow
    chess_com_archives = get_chess_com_archives()
    chess_com_saved_files = extract_and_save_chess_com(chess_com_archives)
    chess_com_dbt = run_dbt_chess_com()
    
    chess_com_load_pg = load_chess_com_to_postgres(chess_com_saved_files)
    chess_com_dbt_postgres = run_dbt_chess_com_postgres()
    
    chess_com_saved_files >> chess_com_dbt
    chess_com_saved_files >> chess_com_load_pg >> chess_com_dbt_postgres

    # Lichess pipeline flow
    lichess_validation = validate_lichess_token()
    lichess_games_count = extract_stream_lichess()
    lichess_validation >> lichess_games_count
    lichess_dbt = run_dbt_lichess(lichess_games_count)
    
    lichess_load_pg = load_lichess_to_postgres(lichess_games_count)
    lichess_dbt_postgres = run_dbt_lichess_postgres()
    
    #lichess_games_count >> lichess_load_pg >> lichess_dbt_postgres
    lichess_load_pg >> lichess_dbt_postgres


unified_chess_etl_dag()
