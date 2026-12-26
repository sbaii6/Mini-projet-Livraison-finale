"""Petit service interne : lance les traitements Spark à la demande d'Airflow.
Seuls les travaux de la liste ci-dessous sont autorisés."""
import json
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DELTA = "io.delta:delta-spark_2.12:3.2.1"
KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
PG = "org.postgresql:postgresql:42.7.4"


def spark(script, *packages):
    return ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1500m",
            "--conf", "spark.jars.ivy=/ivy",
            "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
            "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
            "--packages", ",".join((DELTA,) + packages), f"/app/{script}"]


JOBS = {
    "bronze_kafka": spark("bronze.py", KAFKA),
    "silver_qualite": spark("silver.py"),
    "gold_cube": spark("gold.py"),
    "entrainement_ml": spark("train.py"),
    "export_postgres": spark("export.py", PG),
    "metriques_flux": spark("metrics.py", PG),
}
VERROU = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def reply(self, code, body):
        data = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        job = self.path.rstrip("/").split("/")[-1]
        if not self.path.startswith("/run/") or job not in JOBS:
            return self.reply(404, {"erreur": "travail inconnu", "autorises": list(JOBS)})
        if not VERROU.acquire(blocking=False):
            return self.reply(409, {"erreur": "un autre travail est en cours"})
        try:
            p = subprocess.run(JOBS[job], capture_output=True, text=True)
            fin = (p.stdout + p.stderr)[-3000:]
            self.reply(200 if p.returncode == 0 else 500,
                       {"job": job, "returncode": p.returncode, "fin_du_journal": fin})
        finally:
            VERROU.release()

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8099), Handler).serve_forever()
