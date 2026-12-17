"""Exercice 1 : traitement des ventes avec l'API DataFrame."""
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

from src.common import get_spark

COLONNES = ["produit", "region", "quantite", "date"]


def charger_brut(spark: SparkSession, chemin: str) -> DataFrame:
    """Lit le CSV (sans en-tête) en gardant tout en string : lecture sans échec."""
    schema = StructType([StructField(c, StringType(), True) for c in COLONNES])
    return spark.read.csv(chemin, schema=schema)


def typer_et_valider(brut: DataFrame) -> DataFrame:
    """Type les colonnes et ajoute 'motif_rejet' (NULL si la ligne est valide)."""
    typé = (brut
            .withColumn("quantite", F.col("quantite").cast("int"))
            .withColumn("date", F.to_date("date", "yyyy-MM-dd")))
    return typé.withColumn(
        "motif_rejet",
        F.when(F.col("produit").isNull() | (F.trim("produit") == ""), "produit manquant")
         .when(F.col("quantite").isNull(), "quantite non numerique ou manquante")
         .when(F.col("quantite") < 0, "quantite negative")
         .when(F.col("date").isNull(), "date invalide"))


def filtrer_2024(valides: DataFrame) -> DataFrame:
    """Garde 2024 avec une borne sur la date (pas de year() appliqué à la colonne)."""
    return valides.filter((F.col("date") >= "2024-01-01") & (F.col("date") < "2025-01-01"))


def total_par_produit(ventes: DataFrame) -> DataFrame:
    return (ventes.groupBy("produit")
            .agg(F.sum("quantite").alias("quantite_totale"))
            .orderBy(F.desc("quantite_totale")))


def main(chemin: str = "data/raw/ventes.csv") -> None:
    spark = get_spark("ex1-ventes")
    diag = typer_et_valider(charger_brut(spark, chemin))
    valides = diag.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    resultat = total_par_produit(filtrer_2024(valides))
    resultat.show()
    spark.stop()


if __name__ == "__main__":
    main()
