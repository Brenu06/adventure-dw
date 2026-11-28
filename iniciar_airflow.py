"""Inicialização do Airflow. Não prepara nem carrega os bancos de vendas.

As Connections adventureworks_source e adventureworks_etl são cadastradas
manualmente na interface (Admin -> Connections); nenhuma senha de banco passa por aqui.
"""

import json
import os
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import quote


def main():
    password = os.environ.get("AIRFLOW_DB_PASSWORD")
    user = os.environ.get("AIRFLOW_USER")
    ui_password = os.environ.get("AIRFLOW_PASSWORD")
    if not all((password, user, ui_password)):
        raise SystemExit("Confira AIRFLOW_DB_PASSWORD, AIRFLOW_USER e AIRFLOW_PASSWORD no .env.")
    if any(character in user for character in ":,\r\n") or user.strip() != user:
        raise SystemExit("AIRFLOW_USER contém caracteres inválidos.")
    # O Simple Auth Manager lê o mapa usuário/senha antes de iniciar a interface.
    path = Path(os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"])
    path.parent.mkdir(parents=True, exist_ok=True)
    users = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    if not isinstance(users, dict):
        raise SystemExit("O arquivo de senhas do Airflow deve conter um objeto JSON.")
    users[user] = ui_password
    descriptor, temporary = tempfile.mkstemp(prefix=".airflow-passwords-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(users, stream, ensure_ascii=False)
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)
    os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS"] = f"{user}:admin"
    # A URI fica somente no ambiente do processo, sem aparecer no comando ou no log.
    os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = (
        "postgresql+psycopg2://airflow:" + quote(password, safe="") + "@airflow-db:5432/airflow"
    )
    try:
        subprocess.run(["airflow", "db", "migrate"], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        # Pool que protege a origem: no máximo duas extrações simultâneas no SQL Server.
        subprocess.run(["airflow", "pools", "set", "origem_sqlserver", "2",
                        "Leituras simultâneas permitidas no banco de produção"], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception:
        raise SystemExit("Inicialização interrompida: confira o banco de metadados.") from None
    os.execvp("airflow", ["airflow", "standalone"])


if __name__ == "__main__":
    main()
