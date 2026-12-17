"""Vérifie le pipeline de l'ex.1 contre la vérité terrain du générateur."""
import json
from pyspark.sql import functions as F

from src.common import get_spark
from src.ex1_ventes import (charger_brut, typer_et_valider,
                            filtrer_2024, total_par_produit)

spark = get_spark("verif-gros")

with open("data/generated/ventes_attendu.json", encoding="utf-8") as f:
    ref = json.load(f)

diag = typer_et_valider(charger_brut(spark, "data/generated/ventes_gros.csv"))
valides = diag.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")

obtenu = {r["produit"]: r["quantite_totale"]
          for r in total_par_produit(filtrer_2024(valides)).collect()}
nb_rejets = diag.filter(F.col("motif_rejet").isNotNull()).count()

print("Produits identiques      :", obtenu == ref["attendu_2024"])
print("Rejets Spark / attendus  :", nb_rejets, "/", ref["lignes_sales"])
for p in sorted(ref["attendu_2024"])[:3]:
    print(" ", p, "spark =", obtenu.get(p), "| attendu =", ref["attendu_2024"][p])

spark.stop()
