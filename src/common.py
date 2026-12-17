"""Utilitaires partagés."""
from pyspark.sql import SparkSession


def get_spark(app_name: str, master: str = "local[2]") -> SparkSession:
    spark = (SparkSession.builder.master(master).appName(app_name)
             .config("spark.sql.ansi.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
