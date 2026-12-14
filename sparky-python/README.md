# sparky-pyspark (PoC)

Fast Apache Spark 4.2, Delta Lake, Apache Iceberg, and in-memory Kafka for PySpark `pytest` suites.

## Local development

```bash
# 1. Build Sparky JARs from the repo root
sbt "sparkyCore/packageBin; sparkyDeltaLake/packageBin; sparkyIceberg/packageBin; sparkyKafka/packageBin; sparkyTestkit/packageBin"

# 2. Sync JARs into the Python package
python3 sparky-python/scripts/sync_jars.py

# 3. Install editable into a venv (with JDK 21 on JAVA_HOME)
sparky-python/.venv/bin/pip install --no-build-isolation --no-deps -e sparky-python
```
