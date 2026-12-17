"""Utilitaires partagés."""
import os

from pyspark.sql import SparkSession


def get_spark(app_name: str, master: str | None = None) -> SparkSession:
    """Crée la SparkSession. Le master vient, par ordre de priorité :
    de l'argument, de la variable d'environnement SPARK_MASTER, sinon local[2]."""
    master = master or os.environ.get("SPARK_MASTER", "local[2]")
    spark = (SparkSession.builder.master(master).appName(app_name)
             .config("spark.sql.ansi.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
