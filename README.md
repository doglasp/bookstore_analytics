# ELT Livros (Prefect + DuckDB + dbt)

Este projeto implementa um pipeline ELT moderno e eficiente para processar dados de livros, movendo dados do Postgres para o DuckDB e transformando-os com dbt.

## Arquitetura

1.  **Extract & Load (EL)**: Utiliza `DuckDB Postgres Scanner` para conectar diretamente ao Postgres e carregar dados para um arquivo local (`dev.duckdb`). Isso é realizado via **Prefect**.
2.  **Transform (T)**: Utiliza **dbt** (com adaptador `dbt-duckdb`) para limpar e modelar os dados (camada de staging).

## Pré-requisitos

- Python 3.10+
- Servidor Postgres rodando (com banco `bookstore`)
- Prefect Server (local)

## Configuração

1.  **Ambiente Virtual**:
    ```bash
    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r ../requirements.txt
    ```

2.  **Variáveis de Ambiente**:
    Crie um arquivo `.env` na raiz (baseado no exemplo abaixo) com as credenciais do seu banco Postgres e URL do Prefect:
    ```bash
    PG_USER=postgres
    PG_PASS=sua_senha
    PG_HOST=localhost
    PG_PORT=5433
    PG_DB=bookstore
    PREFECT_API_URL=http://127.0.0.1:4200/api
    ```

3.  **Configurar Blocos do Prefect**:
    Execute o script de setup para criar os blocos de credenciais (Secrets) de forma segura:
    ```bash
    python books/setup_blocks.py
    ```

## Execução

1.  Inicie o servidor Prefect (se não estiver rodando):
    ```bash
    prefect server start
    ```

2.  Execute o fluxo:
    ```bash
    python books/flow.py
    ```

## Estrutura do Projeto

- `books/flow.py`: Script do fluxo Prefect (Orquestração e EL).
- `books/setup_blocks.py`: Script para configurar segredos no Prefect.
- `books/models/`: Modelos SQL do dbt.
- `books/profiles.yml`: Configuração local de conexão do dbt com DuckDB.
