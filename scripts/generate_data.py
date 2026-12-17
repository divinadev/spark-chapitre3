"""Génère un gros ventes.csv reproductible + le résultat attendu (vérité terrain)."""
import argparse
import json
import random
from datetime import date, timedelta

PRODUITS = [f"produit_{i:02d}" for i in range(20)]
REGIONS = ["Paris", "Lyon", "Marseille", "Lille", "Nantes",
           "Toulouse", "Nice", "Bordeaux", "Rennes", "Dijon"]
TAUX_SALE = 0.01  # 1 % de lignes invalides


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=5_000_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default="data/generated/ventes_gros.csv")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    debut = date(2023, 1, 1)
    attendu = {}
    nb_sales = 0

    with open(args.out, "w", encoding="utf-8") as f:
        for _ in range(args.n):
            produit = rng.choice(PRODUITS)
            region = rng.choice(REGIONS)
            quantite = rng.randint(1, 50)
            jour = debut + timedelta(days=rng.randrange(1096))  # 2023 à 2025
            champs = [produit, region, str(quantite), jour.isoformat()]

            if rng.random() < TAUX_SALE:
                nb_sales += 1
                type_defaut = rng.randrange(4)
                if type_defaut == 0:
                    champs[0] = ""
                elif type_defaut == 1:
                    champs[2] = "abc"
                elif type_defaut == 2:
                    champs[2] = str(-quantite)
                else:
                    champs[3] = "2024-13-45"
            elif jour.year == 2024:
                attendu[produit] = attendu.get(produit, 0) + quantite

            f.write(",".join(champs) + "\n")

    with open("data/generated/ventes_attendu.json", "w", encoding="utf-8") as f:
        json.dump({"attendu_2024": attendu, "lignes_sales": nb_sales,
                   "lignes_total": args.n}, f, indent=2, sort_keys=True)
    print(f"{args.n} lignes écrites, dont {nb_sales} invalides")


if __name__ == "__main__":
    main()
