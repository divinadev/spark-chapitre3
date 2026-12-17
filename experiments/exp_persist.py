"""Niveaux de stockage : temps de chaque action, plan avec cache."""
import statistics
import time

from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.common import get_spark
from src.ex1_ventes import charger_brut, typer_et_valider, filtrer_2024

CHEMIN = "data/generated/ventes_gros.csv"
REPETITIONS = 3

spark = get_spark("exp-persist")


def construire():
    diag = typer_et_valider(charger_brut(spark, CHEMIN))
    valides = diag.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    return filtrer_2024(valides).select("produit", "region", "quantite")


def action_produit(df):
    df.groupBy("produit").agg(F.sum("quantite")).collect()


def action_region(df):
    df.groupBy("region").agg(F.sum("quantite")).collect()


# --- Partie 1 : ce que cache() change ---
df = construire().cache()
print("Niveau par défaut de cache() :", df.storageLevel)
print("\n--- Plan avec cache posé (avant toute action) ---")
df.groupBy("produit").agg(F.sum("quantite")).explain("formatted")
df.unpersist()
spark.catalog.clearCache()


# --- Partie 2 : temps de chaque action séparément ---
def chrono(niveau):
    spark.catalog.clearCache()
    df = construire()
    if niveau is not None:
        df = df.persist(niveau)
    t0 = time.perf_counter()
    action_produit(df)
    t1 = time.perf_counter()
    action_region(df)
    t2 = time.perf_counter()
    df.unpersist(blocking=True)
    return t1 - t0, t2 - t1


NIVEAUX = {"aucun": None,
           "MEMORY_ONLY": StorageLevel.MEMORY_ONLY,
           "MEMORY_AND_DISK": StorageLevel.MEMORY_AND_DISK,
           "DISK_ONLY": StorageLevel.DISK_ONLY}

chrono(None)  # échauffement
mesures = {n: [] for n in NIVEAUX}
for _ in range(REPETITIONS):            # on alterne les niveaux à chaque tour
    for nom, niv in NIVEAUX.items():
        mesures[nom].append(chrono(niv))

print(f"\n{CHEMIN} | local[2] | {REPETITIONS} répétitions | médianes en secondes")
print(f"{'niveau':16s} {'action 1':>9s} {'action 2':>9s} {'total':>7s}")
for nom, lst in mesures.items():
    a1 = statistics.median(x[0] for x in lst)
    a2 = statistics.median(x[1] for x in lst)
    print(f"{nom:16s} {a1:9.2f} {a2:9.2f} {a1 + a2:7.2f}")

spark.stop()
