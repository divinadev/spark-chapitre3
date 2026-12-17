"""Lecture des plans d'exécution du pipeline de l'exercice 1."""
from pyspark.sql import functions as F

from src.common import get_spark
from src.ex1_ventes import (charger_brut, typer_et_valider,
                            filtrer_2024, total_par_produit)

spark = get_spark("exp-explain")

diag = typer_et_valider(charger_brut(spark, "data/raw/ventes.csv"))
valides = diag.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
resultat = total_par_produit(filtrer_2024(valides))

print("\n===== explain(True) : plans logiques + physique =====")
resultat.explain(True)

print("\n===== explain('formatted') : plan physique lisible =====")
resultat.explain("formatted")

spark.stop()
