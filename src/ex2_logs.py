"""Exercice 2 : comptage des types d'erreurs dans des logs, avec les RDD."""
import re

from src.common import get_spark

# Format attendu : "2024-01-12 10:15:32 ERROR: DiskFull on node-1"
MOTIF = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} ERROR: (\w+)")


def extraire_type(ligne: str) -> list:
    """Retourne [(type, 1)] pour une ligne d'erreur valide, [] sinon."""
    m = MOTIF.match(ligne)
    return [(m.group(1), 1)] if m else []


def compter_erreurs(rdd):
    """Narrow (flatMap) puis wide (reduceByKey, avec combinaison côté map)."""
    return rdd.flatMap(extraire_type).reduceByKey(lambda a, b: a + b)


def top_erreurs(comptes, n: int = 10) -> list:
    """Les n types les plus fréquents, sans tri global (ordre stable en cas d'égalité)."""
    return comptes.takeOrdered(n, key=lambda kv: (-kv[1], kv[0]))


def main(chemin: str = "data/raw/logs.txt") -> None:
    spark = get_spark("ex2-logs")
    comptes = compter_erreurs(spark.sparkContext.textFile(chemin))
    print(top_erreurs(comptes))
    spark.stop()


if __name__ == "__main__":
    main()
