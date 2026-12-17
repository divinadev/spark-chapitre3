"""Comparaison de trois façons de lire ventes.csv (fichier SANS en-tête)."""
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType,
)

CHEMIN = "data/raw/ventes.csv"

spark = SparkSession.builder.master("local[2]").appName("exp-lecture-csv").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

print("\n=== A. Lecture par défaut ===")
df_a = spark.read.csv(CHEMIN)
df_a.printSchema()

print("\n=== B. inferSchema=True ===")
df_b = spark.read.csv(CHEMIN, inferSchema=True)
df_b.printSchema()

print("\n=== C. Schéma explicite ===")
schema = StructType([
    StructField("produit", StringType(), True),
    StructField("region", StringType(), True),
    StructField("quantite", IntegerType(), True),
    StructField("date", DateType(), True),
])
df_c = spark.read.csv(CHEMIN, schema=schema, dateFormat="yyyy-MM-dd")
df_c.printSchema()
df_c.show(truncate=False)

spark.stop()
