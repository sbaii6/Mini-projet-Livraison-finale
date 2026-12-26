import json
from urllib.request import Request, urlopen

from common import env

e = env()
config = {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "app",
    "database.password": e["POSTGRES_PASSWORD"],
    "database.dbname": "amazon",
    "topic.prefix": "amazon",
    "table.include.list": "public.reviews",
    "plugin.name": "pgoutput",
    f"column.mask.hash.v2.SHA-256.with.salt.{e['HASH_SALT']}": "public.reviews.user_id",
}
req = Request("http://localhost:8083/connectors/reviews-cdc/config",
              data=json.dumps(config).encode(), method="PUT",
              headers={"Content-Type": "application/json"})
print("Connecteur enregistré, code", urlopen(req).status)
