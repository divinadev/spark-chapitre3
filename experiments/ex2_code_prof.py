"""Code fourni par le professeur, STRICTEMENT inchangé (sauf obtention de sc)."""
from src.common import get_spark

spark = get_spark("ex2-code-prof")
sc = spark.sparkContext

rdd = sc.textFile("data/raw/logs.txt")
erreurs = rdd.filter(lambda x: "ERROR" in x)
types = erreurs.map(lambda x: (x.split(":")[1], 1))
comptes = types.reduceByKey(lambda a, b: a + b)
resultat = comptes.sortBy(lambda x: x[1], ascending=False)
print(resultat.collect())

spark.stop()
