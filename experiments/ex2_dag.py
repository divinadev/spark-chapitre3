"""Lineage (DAG) du code du prof, sans rien exécuter avant l'inspection."""
from src.common import get_spark

spark = get_spark("ex2-dag")
sc = spark.sparkContext

rdd = sc.textFile("data/raw/logs.txt")
erreurs = rdd.filter(lambda x: "ERROR" in x)
types = erreurs.map(lambda x: (x.split(":")[1], 1))
comptes = types.reduceByKey(lambda a, b: a + b)
resultat = comptes.sortBy(lambda x: x[1], ascending=False)

# Aucune action n'a encore été lancée : on ne fait qu'inspecter le plan.
for nom, r in [("rdd", rdd), ("erreurs", erreurs), ("types", types),
               ("comptes", comptes), ("resultat", resultat)]:
    print(f"{nom:9s} partitions = {r.getNumPartitions()}")

print("\n--- Lineage de resultat ---")
print(resultat.toDebugString().decode())

spark.stop()
