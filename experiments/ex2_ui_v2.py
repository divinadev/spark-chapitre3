"""Version améliorée, Spark UI gardée ouverte pour compter les jobs."""
from src.common import get_spark
from src.ex2_logs import compter_erreurs, top_erreurs

spark = get_spark("ex2-ui-v2")
comptes = compter_erreurs(spark.sparkContext.textFile("data/raw/logs.txt"))
print(top_erreurs(comptes))
input("UI : http://localhost:4040 (onglet Jobs). Entrée pour quitter... ")
spark.stop()
