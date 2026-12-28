# from pyspark.sql import SparkSession
# from delta import configure_spark_with_delta_pip

# def get_spark():
#     builder = (
#         SparkSession.builder.appName("olist")
#         .master("local[*]")
#         .config("spark.driver.memory", "4g")
#         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
#         .config("spark.sql.catalog.spark_catalog",
#                 "org.apache.spark.sql.delta.catalog.DeltaCatalog")
#         .config("spark.sql.warehouse.dir", "spark-warehouse")
#         .enableHiveSupport()
#     )
#     return configure_spark_with_delta_pip(builder).getOrCreate()






# import os
# import sys

# # Windows only: Spark needs winutils.exe and hadoop.dll from this folder
# os.environ["HADOOP_HOME"] = r"C:\hadoop"
# os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

# # Make Spark's worker use the same Python as this script
# os.environ["PYSPARK_PYTHON"] = sys.executable
# os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# from pyspark.sql import SparkSession
# from delta import configure_spark_with_delta_pip


# def get_spark():
#     builder = (
#         SparkSession.builder.appName("olist")
#         .master("local[*]")
#         .config("spark.driver.memory", "4g")
#         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
#         .config("spark.sql.catalog.spark_catalog",
#                 "org.apache.spark.sql.delta.catalog.DeltaCatalog")
#         .config("spark.sql.warehouse.dir", "spark-warehouse")
#         .enableHiveSupport()
#     )
#     return configure_spark_with_delta_pip(builder).getOrCreate()









import os
import sys
from pathlib import Path

# Windows only: Spark needs winutils.exe and hadoop.dll from this folder
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

# Make Spark's worker use the same Python as this script
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Project root = the folder that contains "Notebooks"
ROOT = Path(__file__).resolve().parent.parent
WAREHOUSE = (ROOT / "spark-warehouse").as_posix()
METASTORE = (ROOT / "metastore_db").as_posix()


def get_spark():
    builder = (
        SparkSession.builder.appName("olist")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", WAREHOUSE)
        .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                f"jdbc:derby:;databaseName={METASTORE};create=true")
        .enableHiveSupport()
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark