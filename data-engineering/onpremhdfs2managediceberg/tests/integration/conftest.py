"""Local Spark (OSS PySpark, not Databricks Connect) + embedded Derby HMS. Skips when no JVM Spark is available.

Run:  python -m pytest -q -m integration tests/integration
Optional: H2MI_ICEBERG_JARS=<comma-separated local jar paths> enables the `hms` Iceberg catalog fixtures.
"""
import os
import shutil
import tempfile

import pytest

ADD_OPENS = " ".join(f"--add-opens=java.base/{p}=ALL-UNNAMED" for p in (
    "java.lang", "java.lang.invoke", "java.nio", "java.net", "java.util", "sun.nio.ch"))


def _oss_pyspark() -> bool:
    try:
        import pyspark
    except ImportError:
        return False
    return not os.path.isdir(os.path.join(os.path.dirname(pyspark.__file__), "databricks")) and shutil.which("java")


@pytest.fixture(scope="session")
def spark():
    if not _oss_pyspark():
        pytest.skip("needs OSS pyspark (not Databricks Connect) and a JVM")
    from pyspark.sql import SparkSession

    from h2mi.spark.session import hms_catalog_conf, mandatory_conf

    root = tempfile.mkdtemp(prefix="h2mi_it_")
    b = (SparkSession.builder.master("local[2]").appName("h2mi-it")
         .config("spark.sql.warehouse.dir", f"{root}/wh")
         .config("spark.hadoop.javax.jdo.option.ConnectionURL", f"jdbc:derby:;databaseName={root}/metastore_db;create=true")
         .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={root} {ADD_OPENS}")
         .config("spark.ui.enabled", "false"))
    jars = os.environ.get("H2MI_ICEBERG_JARS")
    conf = {k: v for k, v in mandatory_conf().items() if jars or k != "spark.sql.extensions"}
    if jars:
        b = b.config("spark.jars", jars)
        conf.update(hms_catalog_conf("", warehouse=f"file://{root}/ice", lock_enabled=False))
        conf.pop("spark.sql.catalog.hms.uri")                     # embedded metastore in this JVM
        conf.update({"spark.sql.catalog.local": "org.apache.iceberg.spark.SparkCatalog",   # stands in for MI (§11)
                     "spark.sql.catalog.local.type": "hadoop", "spark.sql.catalog.local.warehouse": f"file://{root}/tgt"})
    for k, v in conf.items():
        b = b.config(k, v)
    s = b.enableHiveSupport().getOrCreate()
    s.sql("SHOW DATABASES").collect()      # initialize the embedded Derby HMS before Iceberg's HiveCatalog connects
    s.h2mi_root = root
    s.h2mi_iceberg = bool(jars)
    yield s
    s.stop()
    shutil.rmtree(root, ignore_errors=True)
