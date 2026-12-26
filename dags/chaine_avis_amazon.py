from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.python import PythonOperator

RUNNER = "http://spark:8099/run/"


def lancer(job):
    r = requests.post(RUNNER + job, timeout=3600)
    print(r.text[-3000:])
    r.raise_for_status()


ETAPES = [
    "bronze_kafka",      # Kafka -> Bronze (données brutes)
    "silver_qualite",    # Bronze -> Silver (nettoyage + Great Expectations)
    "gold_cube",         # Silver -> Gold (cube et alertes)
    "entrainement_ml",   # Gold/Silver -> modèle MLlib suivi dans MLflow
    "export_postgres",   # Gold -> PostgreSQL (Superset)
    "metriques_flux",    # indicateurs de suivi (Grafana)
]

with DAG("chaine_avis_amazon", start_date=datetime(2026, 12, 1), schedule=None, catchup=False,
         tags=["projet", "kappa"],
         default_args={"retries": 1, "retry_delay": timedelta(minutes=1)}) as dag:
    chain(*[PythonOperator(task_id=e, python_callable=lancer, op_args=[e]) for e in ETAPES])
