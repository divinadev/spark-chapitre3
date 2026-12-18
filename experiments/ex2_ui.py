"""Exécute le code du prof puis garde Spark ouvert pour inspecter la Spark UI."""
from src.common import get_spark

spark = get_spark("ex2-ui")
sc = spark.sparkContext

rdd = sc.textFile("data/raw/logs.txt")
erreurs = rdd.filter(lambda x: "ERROR" in x)
types = erreurs.map(lambda x: (x.split(":")[1], 1))
comptes = types.reduceByKey(lambda a, b: a + b)
resultat = comptes.sortBy(lambda x: x[1], ascending=False)
print(resultat.collect())

input("\nSpark UI : http://localhost:4040 (onglet Jobs, puis Stages). Entrée pour quitter... ")
spark.stop()
