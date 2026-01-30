import duckdb
from prefect import flow, task
from prefect_dbt import PrefectDbtRunner
from prefect.blocks.system import Secret
from dotenv import load_dotenv
from pathlib import Path
import os

load_dotenv()

# Caminhos
DBT_PROJECT_DIR = str(Path(__file__).resolve().parent)
DBT_PROFILES_DIR = DBT_PROJECT_DIR 
DB_PATH = "dev.duckdb"

@task(name="Extrair e Carregar (DuckDB Postgres Attach)")
def extract_and_load_optimized():
    print("🚀 Iniciando EL otimizado com DuckDB Postgres Scanner...")

    # Tenta recuperar credenciais do Prefect Block, fallback para env vars ou defaults (segurança)
    try:
        pg_pass = Secret.load("pg-password").get()
        print("🔒 Senha recuperada do Prefect Block 'pg-password'.")
    except ValueError:
        pg_pass = os.getenv("PG_PASS", "postgres")
        print("⚠️ Bloco 'pg-password' não encontrado. Usando variável de ambiente ou default.")

    # Dados de conexão (idealmente também viriam de blocks/config)
    pg_user = os.getenv("PG_USER", "postgres")
    pg_host = os.getenv("PG_HOST", "localhost")
    pg_port = os.getenv("PG_PORT", "5433")
    pg_db   = os.getenv("PG_DB", "bookstore")
    
    # Connection String formato DuckDB
    # postgresql://user:password@host:port/dbname
    pg_dsn = f"postgresql://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}"

    con = duckdb.connect(DB_PATH)
    try:
        # Instala e carrega extensão postgres
        print("🔌 Instalando/Carregando extensão Postgres...")
        con.execute("INSTALL postgres; LOAD postgres;")
        
        # ATTACH do banco Postgres - isso faz o DuckDB "ver" o Postgres sem copiar tudo pra memória RAM (zero-copy / streaming)
        # O attach cria um banco virtual. Vamos chamar de 'pg_db_source'
        print(f"🔗 Anexando banco Postgres ({pg_host}:{pg_port})...")
        con.execute(f"ATTACH '{pg_dsn}' AS pg_db_source (TYPE POSTGRES);")

        con.execute("CREATE SCHEMA IF NOT EXISTS raw_data")

        # Copia dados diretamente do Postgres para o DuckDB (tabela nativa)
        # É muito mais rápido que pandas.read_sql
        print("📦 Copiando dados da tabela 'books' para 'raw_data.books'...")
        con.execute("""
            CREATE OR REPLACE TABLE raw_data.books AS 
            SELECT * FROM pg_db_source.public.books
        """)
        
        count = con.execute("SELECT COUNT(*) FROM raw_data.books").fetchone()[0]
        print(f"✅ Carga concluída! {count} linhas inseridas.")

    except Exception as e:
        raise Exception(f"❌ Erro no processo EL: {e}")
    finally:
        con.close()
        # O attach é perdido quando fecha a conexão, o que é ok, pois persistimos em raw_data.books

@flow(name="ELT Livros Profissional")
def fluxo_elt_livros_v2():
    extract_and_load_optimized()

    print("running dbt...")
    
    runner = PrefectDbtRunner()
    
    # dbt debsug
    runner.invoke(
        ["debug"],
        project_dir=DBT_PROJECT_DIR,
        profiles_dir=DBT_PROFILES_DIR,
    )

    # dbt build (roda seeds, run, tests, snapshots)
    runner.invoke(
        ["build"],
        project_dir=DBT_PROJECT_DIR,
        profiles_dir=DBT_PROFILES_DIR,
    )

if __name__ == "__main__":
    fluxo_elt_livros_v2()