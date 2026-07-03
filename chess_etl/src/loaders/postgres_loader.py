"""
Postgres Loader — RAW Layer.

Lê arquivos Parquet da extração e insere em tabelas RAW no PostgreSQL usando SQLAlchemy.
"""
import logging
import pandas as pd
from airflow.hooks.base import BaseHook
from sqlalchemy import create_engine

logger = logging.getLogger(__name__)

def load_parquet_to_postgres(parquet_paths: list[str], table_name: str, schema: str = "public") -> int:
    """
    Lê os caminhos de arquivos parquet informados e faz o 'append' deles no Postgres.
    """
    if not parquet_paths:
        logger.info("Nenhum arquivo Parquet para carregar na tabela %s", table_name)
        return 0

    conn = BaseHook.get_connection("localhost")
    engine_uri = f"postgresql+psycopg2://{conn.login}:{conn.password}@{conn.host}:{conn.port or 5432}/{conn.schema or 'Xadrez'}"
    engine = create_engine(engine_uri)

    total_rows = 0
    for path in parquet_paths:
        logger.info("Lendo parquet %s", path)
        try:
            df = pd.read_parquet(path)
            if df.empty:
                continue
                
            logger.info("Carregando %d linhas para %s.%s", len(df), schema, table_name)
            
            with engine.begin() as connection:
                df.to_sql(
                    name=table_name,
                    schema=schema,
                    con=connection,
                    if_exists="append",
                    index=False,
                    chunksize=1000,
                    method="multi"
                )
            total_rows += len(df)
        except Exception as e:
            logger.error("Erro ao inserir dados de %s: %s", path, e)
            raise

    logger.info("Total de %d linhas inseridas na tabela %s.%s", total_rows, schema, table_name)
    return total_rows
