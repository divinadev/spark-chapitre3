"""Tests de l'exercice 2 (RDD)."""
import os

from src.ex2_logs import compter_erreurs, extraire_type, top_erreurs

LOGS = os.path.join(os.path.dirname(__file__), "..", "data", "raw", "logs.txt")


def test_extraire_type_ligne_valide():
    assert extraire_type("2024-01-12 10:15:32 ERROR: DiskFull on node-1") == [("DiskFull", 1)]


def test_extraire_type_ignore_les_pieges():
    for ligne in ["2024-01-12 10:18:30 INFO: no ERROR found in last check",
                  "2024-01-12 10:00:00 WARN: ERROR rate high",
                  "### ligne corrompue ###",
                  "ERROR sans deux-points",
                  ""]:
        assert extraire_type(ligne) == [], ligne   # et jamais d'exception


def test_bug_du_code_du_prof():
    """Documente pourquoi split(':')[1] est faux : on obtient les minutes."""
    ligne = "2024-01-12 10:15:32 ERROR: DiskFull on node-1"
    assert ligne.split(":")[1] == "15"
    assert ligne.split(":")[1] != extraire_type(ligne)[0][0]


def test_compter_erreurs(spark):
    lignes = ["2024-01-12 10:00:00 ERROR: A x", "2024-01-12 10:00:01 ERROR: A y",
              "2024-01-12 10:00:02 ERROR: B z", "2024-01-12 10:00:03 INFO: ERROR"]
    rdd = spark.sparkContext.parallelize(lignes, 2)
    assert dict(compter_erreurs(rdd).collect()) == {"A": 2, "B": 1}


def test_top_erreurs_egalite_deterministe(spark):
    rdd = spark.sparkContext.parallelize([("b", 2), ("a", 2), ("c", 1)], 2)
    assert top_erreurs(rdd, 2) == [("a", 2), ("b", 2)]


def test_fichier_de_reference(spark):
    comptes = compter_erreurs(spark.sparkContext.textFile(LOGS))
    assert top_erreurs(comptes) == [("DiskFull", 3), ("Timeout", 2), ("NullPointer", 1)]
