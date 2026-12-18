"""reduceByKey vs groupByKey, et sortBy+collect vs takeOrdered, sur gros logs."""
import json
import statistics
import time

from src.common import get_spark
from src.ex2_logs import extraire_type, compter_erreurs, top_erreurs

CHEMIN = "data/generated/logs_gros.txt"
REPETITIONS = 3

spark = get_spark("exp-logs")
sc = spark.sparkContext
with open("data/generated/logs_attendu.json", encoding="utf-8") as f:
    REF = json.load(f)["attendu"]


def v_reduce():
    return dict(sc.textFile(CHEMIN).flatMap(extraire_type)
                .reduceByKey(lambda a, b: a + b).collect())


def v_group():
    return dict(sc.textFile(CHEMIN).flatMap(extraire_type)
                .groupByKey().mapValues(lambda v: sum(v)).collect())


def v_sortby():
    comptes = compter_erreurs(sc.textFile(CHEMIN))
    return dict(comptes.sortBy(lambda x: x[1], ascending=False).collect())


def v_takeordered():
    return dict(top_erreurs(compter_erreurs(sc.textFile(CHEMIN)), 10))


VARIANTES = {"reduceByKey": v_reduce, "groupByKey": v_group,
             "sortBy+collect": v_sortby, "takeOrdered": v_takeordered}

print("Vérification des résultats contre la vérité terrain :")
for nom, fn in VARIANTES.items():
    print(f"  {nom:15s} correct = {fn() == REF}")

mesures = {n: [] for n in VARIANTES}
for _ in range(REPETITIONS):
    for nom, fn in VARIANTES.items():
        t0 = time.perf_counter()
        fn()
        mesures[nom].append(time.perf_counter() - t0)

print(f"\n{CHEMIN} | local[2] | {REPETITIONS} répétitions | secondes")
for nom, t in mesures.items():
    print(f"{nom:15s} " + " ".join(f"{x:6.2f}" for x in t)
          + f" | médiane = {statistics.median(t):.2f}")

spark.stop()
