"""
Postgres Loader — RAW Layer.

Lê arquivos Parquet da extração e insere em tabelas RAW no PostgreSQL usando SQLAlchemy.
"""
import logging
import pandas as pd
from airflow.hooks.base import BaseHook
from sqlalchemy import create_engine, text

logger = logging.getLogger(__name__)

def load_parquet_to_postgres(parquet_paths: list[str], table_name: str, schema: str = "public") -> int:
    """
    Lê os caminhos de arquivos parquet informados e faz o 'append' deles no Postgres garantindo idempotência.
    """
    if not parquet_paths:
        logger.info("Nenhum arquivo Parquet para carregar na tabela %s", table_name)
        return 0

    conn = BaseHook.get_connection("localhost")
    engine_uri = conn.get_uri()
    if "?" in engine_uri:
        engine_uri = engine_uri.split("?", 1)[0]
        
    if engine_uri.startswith("postgres://"):
        engine_uri = engine_uri.replace("postgres://", "postgresql+psycopg2://", 1)
    elif engine_uri.startswith("postgresql://"):
        engine_uri = engine_uri.replace("postgresql://", "postgresql+psycopg2://", 1)
        
    engine = create_engine(engine_uri)

    total_rows = 0
    for path in parquet_paths:
        logger.info("Lendo parquet %s", path)
        try:
            df = pd.read_parquet(path)
            if df.empty:
                continue
                
            logger.info("Carregando %d linhas para %s.%s", len(df), schema, table_name)
            
            try:
                with engine.begin() as connection:
                    # Garante idempotência deletando registros pré-existentes com o mesmo game_id
                    game_ids = df["game_id"].dropna().unique().tolist()
                    if game_ids:
                        delete_stmt = text(f"DELETE FROM {schema}.{table_name} WHERE game_id = ANY(:game_ids)")
                        connection.execute(delete_stmt, {"game_ids": game_ids})

                    df.to_sql(
                        name=table_name,
                        schema=schema,
                        con=connection,
                        if_exists="append",
                        index=False,
                        chunksize=1000,
                        method="multi"
                    )
            except Exception as e:
                logger.warning(
                    "Erro ao inserir dados na tabela %s.%s (%s). "
                    "Isso pode indicar um conflito de schema. Recriando tabela...",
                    schema, table_name, e
                )
                with engine.begin() as connection:
                    df.to_sql(
                        name=table_name,
                        schema=schema,
                        con=connection,
                        if_exists="replace",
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
