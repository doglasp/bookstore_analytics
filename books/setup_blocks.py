from prefect.blocks.system import Secret
from dotenv import load_dotenv
import os

def setup_blocks():
    """
    Lê as credenciais do arquivo .env e cria/atualiza os blocos do Prefect.
    """
    print("🛠️  Carregando variáveis de ambiente do .env...")
    load_dotenv()

    pg_password_value = os.getenv("PG_PASS")
    if not pg_password_value:
        print("❌ Erro: Variável PG_PASS não encontrada no .env")
        return

    print("🔐 Configurando bloco Secret 'pg-password' no Prefect...")
    Secret(value=pg_password_value).save(name="pg-password", overwrite=True)
    print("✅ Bloco criado/atualizado com sucesso!")

if __name__ == "__main__":
    setup_blocks()
