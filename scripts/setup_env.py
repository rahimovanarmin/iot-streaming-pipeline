"""Create local credentials without replacing an existing .env."""
import secrets
from pathlib import Path

path = Path(__file__).resolve().parents[1] / ".env"
if path.exists():
    print(".env already exists; keeping your existing credentials.")
else:
    with path.open("x", encoding="utf-8") as file:
        file.write("POSTGRES_PASSWORD=" + secrets.token_hex(24) + "\n")
    print(".env created. It is ignored by Git.")
