"""Local Apache Spark session factory with Windows winutils-free Parquet support."""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import pyspark
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

WINFS_DIR = Path(__file__).resolve().parent / "winfs"
WINFS_JAVA = WINFS_DIR / "WindowsBareLocalFileSystem.java"
WINFS_JAR = WINFS_DIR / "windows-bare-localfs.jar"
WINFS_CLASS = "uttarakhand.spark.WindowsBareLocalFileSystem"


def _has_winutils() -> bool:
    hadoop_home = os.environ.get("HADOOP_HOME") or os.environ.get("hadoop.home.dir")
    if hadoop_home and (Path(hadoop_home) / "bin" / "winutils.exe").is_file():
        return True
    return shutil.which("winutils.exe") is not None


def _ensure_winfs_jar() -> Path:
    """Ensure the tiny Windows local FileSystem adapter JAR exists, compiling if needed."""
    if WINFS_JAR.is_file() and WINFS_JAR.stat().st_mtime >= WINFS_JAVA.stat().st_mtime:
        return WINFS_JAR

    javac = shutil.which("javac")
    jar_tool = shutil.which("jar")
    if not javac or not jar_tool:
        raise RuntimeError(
            "Windows Parquet writes without HADOOP_HOME/winutils.exe require JDK "
            "'javac' and 'jar' to compile WindowsBareLocalFileSystem.java."
        )

    spark_jars_dir = Path(pyspark.__file__).resolve().parent / "jars"
    classpath = f"{spark_jars_dir}{os.sep}*"

    with tempfile.TemporaryDirectory(prefix="uttarakhand_winfs_") as tmpdir:
        classes_dir = Path(tmpdir) / "classes"
        classes_dir.mkdir(parents=True, exist_ok=True)
        logger.info("Compiling WindowsBareLocalFileSystem adapter JAR: %s", WINFS_JAR)
        subprocess.run(
            [javac, "-cp", classpath, "-d", str(classes_dir), str(WINFS_JAVA)],
            check=True,
        )
        WINFS_JAR.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [jar_tool, "cf", str(WINFS_JAR), "-C", str(classes_dir), "."],
            check=True,
        )
    return WINFS_JAR


def configure_python_spark_env() -> None:
    """Align SPARK_HOME and Python interpreter paths before starting the JVM."""
    pyspark_dir = str(Path(pyspark.__file__).resolve().parent)
    os.environ.setdefault("SPARK_HOME", pyspark_dir)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def create_spark_session(
    app_name: str = "UttarakhandTrekIntelligence-Phase3",
    master: str = "local[2]",
    shuffle_partitions: int = 4,
    log_level: str = "ERROR",
) -> tuple[SparkSession, dict[str, Any]]:
    """Build a local SparkSession and return ``(spark, runtime_info)``.

    On Windows without ``HADOOP_HOME/winutils.exe``, attaches the project-local
    :class:`WindowsBareLocalFileSystem` adapter so native Spark Parquet read/write
    works cleanly without modifying global OS or Hadoop configuration.
    """
    configure_python_spark_env()

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
    )

    use_winfs = os.name == "nt" and not _has_winutils()
    winfs_jar_path: str | None = None
    if use_winfs:
        jar_file = _ensure_winfs_jar()
        winfs_jar_path = str(jar_file)
        builder = (
            builder.config("spark.driver.extraClassPath", winfs_jar_path)
            .config("spark.hadoop.fs.file.impl", WINFS_CLASS)
            .config("spark.hadoop.fs.file.impl.disable.cache", "true")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(log_level)

    hadoop_version = "unknown"
    try:
        hadoop_version = str(spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion())
    except Exception:
        pass

    runtime_info: dict[str, Any] = {
        "app_name": app_name,
        "master": master,
        "spark_version": spark.version,
        "pyspark_version": pyspark.__version__,
        "hadoop_version": hadoop_version,
        "python_executable": sys.executable,
        "python_version": sys.version.split()[0],
        "platform": sys.platform,
        "windows_bare_localfs_enabled": use_winfs,
        "windows_bare_localfs_jar": winfs_jar_path,
        "shuffle_partitions": shuffle_partitions,
    }
    logger.info(
        "Initialized Spark %s (Hadoop %s, master=%s, winfs_adapter=%s)",
        spark.version,
        hadoop_version,
        master,
        use_winfs,
    )
    return spark, runtime_info


def stop_spark_session(spark: SparkSession | None) -> None:
    """Safely stop a SparkSession if active."""
    if spark is None:
        return
    try:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")
    except Exception as exc:
        logger.warning("Warning while stopping SparkSession: %s", exc)
