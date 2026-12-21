# sparky-pyspark (PoC)

Fast Apache Spark 4.2, Delta Lake, Apache Iceberg, and native Kafka in Docker for PySpark `pytest` suites.

## Local development

```bash
# 1. Build Sparky JARs from the repo root
sbt "sparkyCore/packageBin; sparkyDeltaLake/packageBin; sparkyIceberg/packageBin; sparkyKafka/packageBin; sparkyTestkit/packageBin"

# 2. Sync JARs into the Python package
python3 sparky-python/scripts/sync_jars.py

# 3. Install editable into a venv (with JDK 21 on JAVA_HOME)
sparky-python/.venv/bin/pip install --no-build-isolation --no-deps -e sparky-python
```

## Kafka tests

Use a session-scoped `spark` fixture with `SparkySession.builder.with_kafka().getOrCreate()`.
The `sparky_kafka` fixture starts one native Docker container per pytest worker on first use.
Choose unique topic names for each test and pass them to your application.

```python
from uuid import uuid4

def test_publish(sparky_kafka):
    topic = f"orders-{uuid4().hex}"
    sparky_kafka.create_topic(topic)
    try:
        sparky_kafka.send(topic, "order-1")
        assert sparky_kafka.read_strings(topic) == ["order-1"]
    finally:
        sparky_kafka.delete_topic(topic)
```

For a running cluster, use `.with_kafka(docker=False)` and
`with DockerKafka.connect(spark, bootstrap_servers) as broker:` from `sparky_pyspark`.
