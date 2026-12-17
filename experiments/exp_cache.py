"""Cache vs sans cache : deux agrégations réutilisant les ventes 2024 valides."""
import statistics
import time

from pyspark.sql import functions as F

from src.common import get_spark
from src.ex1_ventes import charger_brut, typer_et_valider, filtrer_2024

CHEMIN = "data/generated/ventes_gros.csv"
REPETITIONS = 3

spark = get_spark("exp-cache")


def construire():
    diag = typer_et_valider(charger_brut(spark, CHEMIN))
    valides = diag.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    return filtrer_2024(valides).select("produit", "region", "quantite")


def deux_actions(df):
    """Deux actions distinctes sur le même DataFrame."""
    df.groupBy("produit").agg(F.sum("quantite")).collect()
    df.groupBy("region").agg(F.sum("quantite")).collect()


def chrono(avec_cache: bool) -> float:
    spark.catalog.clearCache()
    df = construire()
    if avec_cache:
        df = df.cache()          # lazy : rien n'est stocké ici
    debut = time.perf_counter()
    deux_actions(df)             # 1re action : remplit le cache ; 2e : le lit
    duree = time.perf_counter() - debut
    df.unpersist()
    return duree


chrono(False)  # échauffement : JVM, cache disque de l'OS, compilation du code

resultats = {"sans cache": [], "avec cache": []}
for _ in range(REPETITIONS):          # on alterne pour limiter le biais d'ordre
    resultats["sans cache"].append(chrono(False))
    resultats["avec cache"].append(chrono(True))

print(f"\nFichier : {CHEMIN} | local[2] | {REPETITIONS} répétitions (secondes)")
for nom, t in resultats.items():
    print(f"{nom:10s} | " + " ".join(f"{x:6.2f}" for x in t)
          + f" | médiane = {statistics.median(t):.2f}")

spark.stop()
