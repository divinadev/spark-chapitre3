"""Tests de l'exercice 1 (DataFrame)."""
import os

from pyspark.sql import functions as F

from src.ex1_ventes import (COLONNES, charger_brut, filtrer_2024,
                            total_par_produit, typer_et_valider)

CHEMIN = os.path.join(os.path.dirname(__file__), "..", "data", "raw", "ventes.csv")


def _valides(spark, chemin=CHEMIN):
    diag = typer_et_valider(charger_brut(spark, chemin))
    return diag.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")


def test_types_apres_validation(spark):
    types = dict(typer_et_valider(charger_brut(spark, CHEMIN)).dtypes)
    assert types["quantite"] == "int"
    assert types["date"] == "date"


def test_comptes_et_motifs_de_rejet(spark):
    motifs = [r["motif_rejet"] for r in typer_et_valider(charger_brut(spark, CHEMIN)).collect()]
    assert motifs.count(None) == 8
    assert sorted(m for m in motifs if m) == sorted([
        "produit manquant", "quantite non numerique ou manquante",
        "quantite negative", "date invalide"])


def test_filtre_2024_bornes(spark):
    df = spark.createDataFrame([("a", "Paris", "1", "2023-12-31"),
                                ("a", "Paris", "2", "2024-01-01"),
                                ("a", "Paris", "3", "2024-12-31"),
                                ("a", "Paris", "4", "2025-01-01")], COLONNES)
    valides = typer_et_valider(df).drop("motif_rejet")
    assert filtrer_2024(valides).agg(F.sum("quantite")).first()[0] == 5  # 2 + 3


def test_totaux_de_reference(spark):
    res = {r["produit"]: r["quantite_totale"]
           for r in total_par_produit(filtrer_2024(_valides(spark))).collect()}
    assert res == {"stylo": 13, "cahier": 11, "crayon": 8}


def test_fichier_sans_ligne_valide(spark, tmp_path):
    p = tmp_path / "ventes.csv"
    p.write_text("abc,Paris,x,pas-une-date\n")
    assert total_par_produit(filtrer_2024(_valides(spark, str(p)))).collect() == []
