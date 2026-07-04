# ♟️ Chess ETL Pipeline

Pipeline ETL para extração de partidas de xadrez das APIs **Chess.com** e **Lichess.org**, com persistência na camada **Bronze (Parquet)**, orquestração via **Apache Airflow**, validação local via **dbt + DuckDB**, e suporte a banco relacional **PostgreSQL** com transformações via **dbt**.

---

## Stack

| Camada | Tecnologia |
|---|---|
| Orquestração | Apache Airflow 2.9 (Docker) |
| Extração HTTP | Python + `httpx` (HTTP/2 + gzip) |
| Bronze Storage (Local) | Parquet (PyArrow + snappy) |
| Banco de Dados (Destino) | PostgreSQL 15 |
| Transformação & Validação | dbt-core + dbt-duckdb (DuckDB) / dbt-core + dbt-postgres (PostgreSQL) |
| Backend Airflow | PostgreSQL 15 |
| Containerização | Docker Compose |

---

## Estrutura

```
chess_etl/
├── dags/                        # DAGs do Airflow
│   ├── chess_com_dag.py         # ETL mensal Chess.com (Legado/Individual)
│   ├── lichess_dag.py           # ETL diário Lichess (Legado/Individual)
│   └── unified_chess_dag.py     # [NOVO] ETL Unificado: Chess.com e Lichess em paralelo para DuckDB e PostgreSQL
├── src/
│   ├── extractors/
│   │   ├── chess_com_extractor.py
│   │   └── lichess_extractor.py
│   ├── loaders/
│   │   ├── parquet_loader.py
│   │   └── postgres_loader.py   # [NOVO] Loader para persistência no PostgreSQL (camada RAW)
│   └── utils/
│       ├── http_client.py       # HTTP/2, ETag, retry
│       └── rate_limiter.py      # Serial rate limiter
├── dbt_chess/                   # Projeto dbt para DuckDB (armazenamento local parquet)
│   ├── models/bronze/
│   │   ├── schema.yml
│   │   ├── stg_chess_com_games.sql
│   │   └── stg_lichess_games.sql
│   └── dbt_project.yml
├── dbt_chess_postgres/          # [NOVO] Projeto dbt para PostgreSQL (camada RAW/Bronze)
│   ├── models/bronze/
│   │   ├── schema.yml
│   │   ├── stg_chess_com_games.sql
│   │   └── stg_lichess_games.sql
│   └── dbt_project.yml
├── tests/                       # Testes unitários
├── data/bronze/                 # Bronze Layer Parquet (gerado localmente)
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── .env.example
```

---

## Setup

### 1. Clonar e configurar variáveis de ambiente

```bash
cp .env.example .env
```

Edite `.env` com seu token Lichess (opcional para início) e credenciais do banco:
```
LICHESS_API_TOKEN=seu_token_aqui    # Deixe vazio para usar token mock
LICHESS_USERNAME=Demetrius01
CHESS_COM_USERNAME=demetriusricon
```

### 2. Subir o ambiente

```bash
docker compose up --build -d
```

> O container `airflow-init` cria automaticamente as **Airflow Variables** e conexões com os valores do `.env`.

### 3. Acessar o Airflow UI

**URL:** http://localhost:8080  
**Login:** `admin` / `admin`

---

## Token Lichess — 3 camadas de resolução

O sistema resolve o token automaticamente em ordem de prioridade. Eu fiz esse processo pois da pra baixar informações de usuario sem a necessidade usar um toker de API. O Lichess é muito mais completo que o Chess.com .

```
1. Airflow Variable 'lichess_api_token'   ← PRODUÇÃO (maior prioridade)
2. Variável de ambiente LICHESS_API_TOKEN ← DESENVOLVIMENTO LOCAL
3. MOCK_LICHESS_TOKEN_REPLACE_ME          ← TESTES (sem credenciais)
```

### Para configurar o token real via Airflow UI:

1. Acesse **Admin > Variables** em http://localhost:8080/variable/list/
2. Edite a variável `lichess_api_token`
3. Cole seu token da Lichess (obtido em https://lichess.org/account/oauth/token)
4. Clique em **Save**

> A DAG detectará o token real automaticamente na próxima execução — sem necessidade de reiniciar containers.

---

## DAGs

### `Extracao_Chess_Unificado` (`unified_chess_dag.py`)
Esta é a DAG principal que consolida a execução em paralelo de ambas as plataformas e gerencia a carga tanto para arquivos locais Parquet quanto para o banco relacional PostgreSQL:

- **Schedule:** `0 4 * * *` (diariamente às 04:00)
- **Parâmetros Manuais:** Permite especificar `start_date` e `end_date` no formato `YYYY-MM-DD` para execuções manuais ou backfills via Airflow UI.
- **Fluxo Chess.com:** 
  `get_chess_com_archives` ➔ `extract_and_save_chess_com` (salva local em Parquet na camada Bronze)
  A partir disso, dispara dois fluxos paralelos:
  1. Local (DuckDB): `run_dbt_bronze_chess_com`
  2. PostgreSQL (RAW + Bronze): `load_chess_com_to_postgres` ➔ `run_dbt_bronze_chess_com_postgres`
- **Fluxo Lichess:**
  `validate_lichess_token` ➔ `extract_stream_lichess` (salva local em Parquet na camada Bronze)
  A partir disso, dispara dois fluxos paralelos:
  1. Local (DuckDB): `run_dbt_bronze_lichess`
  2. PostgreSQL (RAW + Bronze): `load_lichess_to_postgres` ➔ `run_dbt_bronze_lichess_postgres`

### `chess_com_etl` (Individual/Legado)
- **Schedule:** `0 3 1 * *` (1º de cada mês às 03:00)
- **Fluxo:** `get_player_profile → get_archives → extract_and_save_parquet → run_dbt_bronze`
- **Output:** `data/bronze/chess_com/demetriusricon/YYYY/MM/games.parquet`

### `lichess_etl` (Individual/Legado)
- **Schedule:** `0 4 * * *` (diariamente às 04:00)
- **Fluxo:** `validate_token → extract_stream_parquet → run_dbt_bronze`
- **Output:** `data/bronze/lichess/demetrius01/YYYY/MM/games.parquet`

---

## Airflow Variables

| Variable | Valor Padrão | Descrição |
|---|---|---|
| `lichess_api_token` | `MOCK_LICHESS_TOKEN_REPLACE_ME` | Token da API Lichess |
| `lichess_username` | `Demetrius01` | Username Lichess |
| `chess_com_username` | `demetriusricon` | Username Chess.com |
| `bronze_base_path` | `/opt/airflow/data/bronze` | Caminho Bronze Layer |
| `historical_months` | `3` | Meses históricos (Chess.com) |

---

## Rodar Testes

```bash
# Instalar dependências localmente
pip install -r requirements.txt

# Rodar testes unitários
pytest tests/ -v

# Rodar testes dbt DuckDB (requer dbt instalado)
cd dbt_chess && dbt test

# Rodar testes dbt PostgreSQL
cd dbt_chess_postgres && dbt test
```

---

## Bronze Layer — Schemas Parquet

### `chess_com_games`
| Campo | Tipo |
|---|---|
| `game_id` | string |
| `url` | string |
| `pgn` | string |
| `time_control` | string |
| `end_time` | timestamp[UTC] |
| `is_rated` | boolean |
| `time_class` | string |
| `rules` | string |
| `white_username` | string |
| `white_rating` | int64 |
| `white_result` | string |
| `black_username` | string |
| `black_rating` | int64 |
| `black_result` | string |
| `ingestion_ts` | timestamp[UTC] |
| `source_month` | string |

### `lichess_games`
| Campo | Tipo |
|---|---|
| `game_id` | string |
| `rated` | boolean |
| `variant` | string |
| `speed` | string |
| `perf` | string |
| `created_at` | timestamp[UTC] |
| `last_move_at` | timestamp[UTC] |
| `status` | string |
| `white_id` | string |
| `white_rating` | int64 |
| `white_result` | string |
| `black_id` | string |
| `black_rating` | int64 |
| `black_result` | string |
| `moves` | string |
| `clock_initial` | int64 |
| `clock_increment` | int64 |
| `ingestion_ts` | timestamp[UTC] |