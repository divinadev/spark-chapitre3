"""Effet de spark.sql.shuffle.partitions, avec et sans AQE (total par produit)."""
import statistics
import time

from pyspark.sql import functions as F

from src.common import get_spark
from src.ex1_ventes import (charger_brut, typer_et_valider,
                            filtrer_2024, total_par_produit)

CHEMIN = "data/generated/ventes_gros.csv"
REPETITIONS = 3
VALEURS = [1, 8, 200, 2000]

spark = get_spark("exp-partitions")


def pipeline():
    diag = typer_et_valider(charger_brut(spark, CHEMIN))
    valides = diag.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    return total_par_produit(filtrer_2024(valides))


def chrono(n_part: int, aqe: bool) -> float:
    spark.conf.set("spark.sql.shuffle.partitions", str(n_part))
    spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
    t0 = time.perf_counter()
    pipeline().collect()
    return time.perf_counter() - t0


chrono(200, True)  # échauffement

mesures = {(n, a): [] for n in VALEURS for a in (False, True)}
for _ in range(REPETITIONS):            # on alterne toutes les configurations
    for (n, a) in mesures:
        mesures[(n, a)].append(chrono(n, a))

print(f"\n{CHEMIN} | local[2] | {REPETITIONS} répétitions | secondes")
print(f"{'partitions':>10s} {'AQE':>5s}   essais" + " " * 18 + "médiane")
for (n, a), t in mesures.items():
    essais = " ".join(f"{x:6.2f}" for x in t)
    print(f"{n:10d} {'on' if a else 'off':>5s}   {essais}   {statistics.median(t):6.2f}")

spark.stop()
