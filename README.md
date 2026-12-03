# ♟️ Chess ETL Pipeline

Pipeline ETL que extrai as partidas de xadrez das APIs **Chess.com** e **Lichess.org**, guarda o JSON bruto em **Parquet**, carrega no **PostgreSQL** (banco `Xadrez`), transforma com **dbt** e serve os gráficos no **Superset**. A orquestração é feita pelo **Apache Airflow**.

---

## Fluxo

```
Chess.com API ─┐
               ├─→ parquet (data/bronze, auditoria) ─→ public.raw_*        (Postgres Xadrez)
Lichess API ───┘                                       ─→ staging.stg_*    (views dbt, histórico completo)
                                                       ─→ gold.gold_rating_evolution (tabela dbt)
                                                       ─→ Superset
```

| Camada | Onde | Quem grava |
|---|---|---|
| Parquet | `data/bronze/<plataforma>/<usuário>/YYYY/MM/games.parquet` | Airflow |
| RAW | `public.raw_chess_com_games`, `public.raw_lichess_games` (uma linha por `game_id`) | Airflow |
| Staging | `staging.stg_chess_com_games`, `staging.stg_lichess_games` (views) | dbt (`dbt_chess_postgres`) |
| Gold | `gold.gold_rating_evolution` (recriada a cada execução) | dbt (`dbt_chess_postgres`) |

O projeto `dbt_chess` (DuckDB) lê os parquets direto e serve **só para estudo e conferência**. Ele não roda na DAG.

---

## Stack

| Camada | Tecnologia |
|---|---|
| Orquestração | Apache Airflow 2.9 (Docker) |
| Extração HTTP | Python + `httpx` (HTTP/2 + gzip) |
| Arquivo bruto | Parquet (PyArrow + snappy) |
| Banco de destino | PostgreSQL 15 (banco `Xadrez`, conexão Airflow `chess_postgres_default`) |
| Transformação | dbt-core + dbt-postgres (produção) · dbt-duckdb (estudo) |
| Visualização | Apache Superset |
| Containerização | Docker Compose |

---

## Estrutura

```
chess_etl/
├── dags/
│   └── unified_chess_dag.py     # DAG única: Chess.com + Lichess → Postgres → dbt
├── src/
│   ├── extractors/              # chess_com_extractor.py, lichess_extractor.py
│   ├── loaders/
│   │   ├── parquet_loader.py    # grava parquet; timestamps inválidos viram NULL (log TIMESTAMP_INVALIDO)
│   │   └── postgres_loader.py   # carga idempotente em public.raw_*
│   └── utils/                   # http_client.py, rate_limiter.py, validation.py (janela de datas)
├── sql/raw_tables.sql           # DDL das tabelas RAW (com índice único em game_id)
├── dbt_chess_postgres/          # PRODUÇÃO: models/staging, models/gold, tests, macros
├── dbt_chess/                   # ESTUDO: mesmos modelos lendo os parquets com DuckDB
├── tests/                       # Testes unitários (pytest)
├── webserver_config.py          # Config do Airflow UI (cookie de sessão próprio)
├── docker-compose.yml
└── .env.example
```

---

## Setup

### 1. Variáveis de ambiente

```bash
cp .env.example .env
```

```
LICHESS_API_TOKEN=lip_seu_token     # obrigatório para o Lichess
LICHESS_USERNAME=Demetrius01
CHESS_COM_USERNAME=demetriusricon
```

### 2. Subir o ambiente

```bash
docker compose up --build -d
```

O `airflow-init` cria as Airflow Variables a partir do `.env`. Se `LICHESS_API_TOKEN` estiver vazio, a Variable `lichess_api_token` **não é alterada**.

### 3. Airflow UI

**URL:** http://localhost:8085 · **Login:** `admin` / `admin`

---

## Token Lichess

Ordem de resolução:

1. Airflow Variable `lichess_api_token`
2. Variável de ambiente `LICHESS_API_TOKEN`

O placeholder `MOCK_LICHESS_TOKEN_REPLACE_ME` é ignorado. Sem token real, a extração falha com "Token Lichess não configurado". Gere o token em https://lichess.org/account/oauth/token (nenhum escopo é necessário) e coloque-o no `.env` ou em **Admin > Variables**.

---

## DAG `Extracao_Chess_Unificado`

- **Schedule:** `0 4 * * *` (diariamente às 04:00 UTC)
- **Janela agendada:** os 7 dias até o fim do intervalo da execução. A sobreposição entre execuções é proposital, porque a carga é idempotente.
- **Execução manual / reprocessamento:** informe `data_inicio` e `data_fim` (`AAAA-MM-DD`). O último dia é incluído por inteiro.

```
extrair_chess_com ─→ carregar_raw_chess_com ─┐
                                             ├─→ executar_dbt (staging + gold + testes)
extrair_lichess   ─→ carregar_raw_lichess   ─┘
```

O `executar_dbt` só roda se as duas cargas tiverem sucesso. Ele também concede leitura ao papel `mcp_read` (Superset) nos schemas `staging` e `gold`.

---

## Airflow Variables

| Variable | Valor padrão | Descrição |
|---|---|---|
| `lichess_api_token` | (vazio) | Token da API Lichess |
| `lichess_username` | `Demetrius01` | Usuário Lichess |
| `chess_com_username` | `demetriusricon` | Usuário Chess.com |
| `bronze_base_path` | `/opt/airflow/data/bronze` | Pasta dos parquets |

---

## Testes

```bash
# Testes unitários
pytest tests/ -v

# dbt de produção (Postgres), dentro do container
docker exec chess_airflow_scheduler dbt build --project-dir /opt/airflow/dbt_chess_postgres --profiles-dir /opt/airflow/dbt_chess_postgres
# (precisa das variáveis DBT_HOST, DBT_USER, DBT_PASSWORD, DBT_PORT e DBT_DBNAME; a DAG as preenche a partir da conexão)

# dbt de estudo (DuckDB, lê os parquets)
docker exec -w /opt/airflow/dbt_chess chess_airflow_scheduler dbt build --profiles-dir .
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