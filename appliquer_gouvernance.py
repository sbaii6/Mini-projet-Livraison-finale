import secrets
import subprocess
from pathlib import Path

from common import env

e = env()
if "LECTEUR_PASSWORD" not in e:
    e["LECTEUR_PASSWORD"] = secrets.token_hex(12)
    with open(".env", "a", encoding="utf-8") as f:
        f.write("\nLECTEUR_PASSWORD=" + e["LECTEUR_PASSWORD"] + "\n")
    print("Mot de passe du compte 'lecteur' créé et ajouté à .env")

sql = "".join(Path("governance", n).read_text(encoding="utf-8") for n in ("catalogue.sql", "securite.sql"))
cmd = ["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "app", "-d", "amazon",
       "-v", "ON_ERROR_STOP=1", "-v", "pwd=" + e["LECTEUR_PASSWORD"]]
r = subprocess.run(cmd, input=sql, text=True, encoding="utf-8", capture_output=True)
print(r.stdout[-1500:])
print(r.stderr[-1500:])
print("TERMINE" if r.returncode == 0 else "ERREUR : voir les messages ci-dessus")
