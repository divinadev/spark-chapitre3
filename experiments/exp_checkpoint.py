"""Lineage avant/après cache et checkpoint (checkpoint déclaré AVANT la 1re action)."""
from src.common import get_spark
from src.ex2_logs import extraire_type

spark = get_spark("exp-checkpoint")
sc = spark.sparkContext
sc.setCheckpointDir("checkpoints")

types = sc.textFile("data/generated/logs_gros.txt").flatMap(extraire_type)
comptes = types.reduceByKey(lambda a, b: a + b)

print("--- 1. lineage initial ---")
print(comptes.toDebugString().decode())

comptes.cache()          # garde en mémoire pour que l'écriture du checkpoint ne recalcule pas
comptes.checkpoint()     # simple déclaration : rien n'est écrit tant qu'aucune action n'a eu lieu
print("\nAvant action -> isCheckpointed :", comptes.isCheckpointed())

comptes.count()          # la 1re action calcule, remplit le cache, puis déclenche l'écriture

print("\n--- 2. après cache() + checkpoint() + action ---")
print(comptes.toDebugString().decode())
print("isCheckpointed :", comptes.isCheckpointed())
print("fichier        :", comptes.getCheckpointFile())

spark.stop()
