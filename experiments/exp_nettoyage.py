"""Lecture en string puis typage contrôlé, avec motif de rejet par ligne."""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

CHEMIN = "data/raw/ventes.csv"

spark = (SparkSession.builder.master("local[2]").appName("exp-nettoyage")
         .config("spark.sql.ansi.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

schema_brut = StructType([StructField(c, StringType(), True)
                          for c in ["produit", "region", "quantite", "date"]])
brut = spark.read.csv(CHEMIN, schema=schema_brut)

type_ = (brut
    .withColumn("quantite_int", F.col("quantite").cast("int"))
    .withColumn("date_d", F.to_date("date", "yyyy-MM-dd")))

diag = type_.withColumn("motif_rejet",
    F.when(F.col("produit").isNull() | (F.trim("produit") == ""), "produit manquant")
     .when(F.col("quantite_int").isNull(), "quantite non numerique")
     .when(F.col("quantite_int") < 0, "quantite negative")
     .when(F.col("date_d").isNull(), "date invalide"))

diag.select("produit", "region", "quantite", "date", "motif_rejet").show(truncate=False)
print("Lignes valides  :", diag.filter(F.col("motif_rejet").isNull()).count())
print("Lignes rejetées :", diag.filter(F.col("motif_rejet").isNotNull()).count())

spark.stop()
