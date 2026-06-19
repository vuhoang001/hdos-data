# Airflow → Spark connection

After `make up`, register the Spark cluster as `spark_default`:

```bash
docker compose exec airflow-webserver airflow connections add spark_default \
  --conn-type spark \
  --conn-host spark://spark-master \
  --conn-port 7077 \
  --conn-extra '{"deploy-mode": "client"}'
```

(Idempotent: re-running just overwrites the same connection.)
