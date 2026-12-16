"""Shared test environment setup for local Spark runs."""

import os
import sys
from pathlib import Path


if os.name == "nt":
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_MASTER", "local[2]")
    project_root = Path(__file__).resolve().parents[1]
    hadoop_home = project_root / ".tools" / "hadoop-3.4.1"
    winutils = hadoop_home / "bin" / "winutils.exe"
    if winutils.is_file():
        os.environ.setdefault("HADOOP_HOME", str(hadoop_home))
        os.environ.setdefault("hadoop.home.dir", str(hadoop_home))
        os.environ["PATH"] = f"{hadoop_home / 'bin'};{os.environ.get('PATH', '')}"

    java_options = os.environ.get("JAVA_TOOL_OPTIONS", "").strip()
    if "-Duser.timezone=" not in java_options:
        os.environ["JAVA_TOOL_OPTIONS"] = f"{java_options} -Duser.timezone=UTC".strip()

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
