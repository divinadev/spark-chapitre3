# Spark – Chapitre 3 : Manipuler Spark pour des traitements distribués

Projet réalisé dans le cadre de la formation **TSAI (option Big Data) – OFPPT/CMC Casablanca-Settat**.
Deux exercices : traitement de ventes avec l'API **DataFrame** (ex. 1) et analyse de logs avec les **RDD** (ex. 2).
Priorité du projet : comprendre le fonctionnement interne de Spark, **vérifier** chaque résultat et **mesurer** chaque optimisation, en distinguant ce qui est mesuré de ce qui est une hypothèse.

## Environnement

| Élément | Version |
|---|---|
| Système | Ubuntu sous WSL2 |
| Java | OpenJDK 11 |
| Python | 3.11 (environnement virtuel créé avec `uv`) |
| PySpark | 3.5.x (3.5.10 affiché dans la Spark UI) |
| Mode d'exécution | `local[2]` (une seule machine, 2 threads) |

## Structure du dépôt

```
spark-chapitre3/
├── data/raw/            # petits jeux de référence écrits à la main (ventes.csv, logs.txt)
├── data/generated/      # gros fichiers générés (non versionnés, voir scripts/)
├── scripts/             # générateurs reproductibles (graine fixe) + vérité terrain
├── src/                 # code propre : common.py, ex1_ventes.py, ex2_logs.py
├── experiments/         # expériences comparatives et inspection des plans / DAG
├── results/             # sorties réelles : plans explain, mesures, lineage
├── tests/               # tests pytest (cas limites, motifs de rejet, bug du prof)
└── requirements.txt     # versions figées
```

## Installation et exécution

```bash
git clone https://github.com/divinadev/spark-chapitre3.git
cd spark-chapitre3
uv venv --python 3.11 .venv && source .venv/bin/activate
uv pip install -r requirements.txt
export PYTHONPATH=$PWD            # les workers Python de Spark doivent importer src

python -m src.ex1_ventes          # exercice 1 sur data/raw/ventes.csv
python -m src.ex2_logs            # exercice 2 sur data/raw/logs.txt
pytest -q                         # 11 tests

# Gros jeux de données reproductibles (graine 42) puis expériences
python scripts/generate_data.py && python scripts/generate_logs.py
python -m experiments.exp_cache   # idem pour exp_persist, exp_partitions, exp_logs, exp_checkpoint
```

Le master est configurable : `SPARK_MASTER=local[4] python -m src.ex1_ventes`.

---

## Exercice 1 : ventes (DataFrame)

### Démarche
1. **Lecture en `string`** puis typage contrôlé (`cast`, `to_date`). Chaque ligne reçoit un **motif de rejet** (produit manquant, quantité non numérique, quantité négative, date invalide) : aucune ligne n'est perdue en silence.
2. **Filtre 2024** par bornes de dates (`>= 2024-01-01` et `< 2025-01-01`).
3. **Agrégation** `groupBy("produit").sum("quantite")`.
4. Le tri n'est pas demandé par l'énoncé : il est fait **uniquement à l'affichage** (`main`), jamais dans la logique métier.

Décision métier : une quantité négative est considérée comme invalide.

### Résultat vérifié
Sur `ventes.csv` (12 lignes : 8 valides, 4 rejetées) : **stylo 13, cahier 11, crayon 8**, identique au calcul à la main.
Sur 5 000 000 lignes générées (50 021 invalides) : les 20 totaux par produit et le nombre de rejets sont **identiques à la vérité terrain** calculée en Python pur par le générateur.

### Ce qu'on a observé
- **`inferSchema=True` n'apporte rien ici** : les 4 colonnes restent en `string` (observé sur le petit fichier avec lignes sales). Notre explication (une valeur invalide suffit à annuler l'inférence de la colonne) est cohérente mais n'a pas été testée en retirant les lignes sales.
- **Typer à la lecture est dangereux** : avec un schéma typé, la date `2024-13-45` a fait échouer le job (`DateTimeParseException`) au premier `show()`, alors que `to_date` sur une colonne `string` renvoie `NULL`. Le mécanisme exact n'a pas été exploré.
- **Plan `explain`** (voir `results/explain_ex1_*.txt`) : un seul nœud `Filter` (validation et bornes fusionnées par Catalyst), *column pruning* (la colonne `region` n'est pas lue), `HashAggregate` partiel puis `Exchange` puis `HashAggregate` final. `PushedFilters` reste **vide** : le filtre porte sur des colonnes converties après lecture.
- **Le `orderBy` initial ajoutait un second `Exchange` et un `Sort`** pour un tri non demandé : supprimé.

### Cache (mesures réelles, 5 M de lignes, `local[2]`, médianes de 3 répétitions, deux actions successives)

| niveau | action 1 (s) | action 2 (s) | total (s) |
|---|---|---|---|
| aucun | 11,50 | 12,50 | 24,00 |
| MEMORY_ONLY | 12,07 | 0,31 | 12,38 |
| MEMORY_AND_DISK | 12,60 | 0,34 | 12,94 |
| DISK_ONLY | 11,03 | 0,24 | 11,27 |

- Le cache ne profite qu'à la **2e action** (le plan montre `InMemoryTableScan`, la lecture du CSV n'est plus refaite).
- **Pour l'énoncé tel quel (une seule action), un cache est inutile** : l'action 1 n'est pas plus rapide avec cache.
- Les écarts entre niveaux de stockage ne sont pas interprétables avec 3 répétitions.
- Niveau par défaut de `cache()` sur un DataFrame, vérifié : `Disk Memory Deserialized 1x Replicated`.
- Une première expérience (total des deux actions) donnait 20,85 s sans cache contre 13,00 s avec. Le même scénario sans cache a ensuite donné 24,00 s : la variabilité d'une exécution à l'autre est notable, d'où la prudence sur les chiffres.

### Partitions de shuffle (médianes, secondes)

| `shuffle.partitions` | AQE désactivé | AQE activé |
|---|---|---|
| 1 | 9,67 | 10,53 |
| 8 | 11,21 | 10,91 |
| 200 (défaut) | 10,39 | 9,58 |
| 2000 | **20,85** | 10,96 |

Seul 2000 partitions **sans AQE** est nettement plus lent. Le plan final avec AQE montre `AQEShuffleRead coalesced` : Spark regroupe les petites partitions. Explication proposée (coût fixe par *task*, la plupart des 2000 partitions étant vides) : cohérente avec les mesures, non mesurée directement.

---

## Exercice 2 : logs (RDD)

### Analyse du code fourni
- **Transformations** : `filter`, `map`, `reduceByKey`, `sortBy`. **Action** : `collect`.
- **Narrow** : `filter`, `map` (fusionnés dans un seul `PythonRDD`). **Wide** : `reduceByKey`, `sortBy`.
- **Bug mis en évidence** : sur `2024-01-12 10:15:32 ERROR: DiskFull on node-1`, `split(":")[1]` vaut `'15'` (les minutes), pas le type d'erreur. Sortie observée du code du professeur : `[('18', 2), ('15', 1), ('16', 1), ('17', 1), ('02', 1), ('30', 1)]` au lieu de `DiskFull x3, Timeout x2, NullPointer x1`. **Aucune erreur n'est levée** : le résultat est silencieusement faux.
- `"ERROR" in x` retient aussi `INFO: no ERROR found...`, et une ligne sans `:` ferait lever un `IndexError`.

### DAG du code fourni (observé avec `toDebugString` et la Spark UI)

```mermaid
flowchart LR
    subgraph S0["Stage 0 · narrow"]
        A[textFile] --> B[filter] --> C["map + combinaison locale<br/>(reduceByKey, côté map)"]
    end
    subgraph S1["Stage 1"]
        D["reduceByKey (fusion)<br/>+ clés de tri"]
    end
    subgraph S2["Stage 2"]
        E["sortBy (tri par plages)"] --> F["collect vers le driver"]
    end
    C -- "shuffle 1" --> D
    D -- "shuffle 2" --> E
```

Spark UI : **3 jobs pour un seul `collect`**. Les jobs 0 et 1 sont libellés `sortBy` : `sortBy` lance des jobs préparatoires dès sa construction (nature exacte de ces jobs : non lue dans l'interface). Le job `collect` affiche `2/2 stages (1 skipped)` et `4/4 tasks (2 skipped)` : Spark réutilise la sortie de shuffle déjà calculée.

### Version améliorée (`src/ex2_logs.py`)

| Point | Code fourni | Version améliorée |
|---|---|---|
| Extraction du type | `split(":")[1]` | regex ancrée sur le niveau `ERROR:` |
| Lignes mal formées | `IndexError` possible | ignorées (`flatMap` renvoie `[]`) |
| Filtre + parsing | `filter` puis `map` | un seul `flatMap` |
| Agrégation | `reduceByKey` | `reduceByKey` (conservé) |
| Tri + retour | `sortBy` + `collect` | `takeOrdered` (pas de tri global) |
| Jobs / shuffles / stages | 3 / 2 / 3 | **1 / 1 / 2** |

Résultat : `[('DiskFull', 3), ('Timeout', 2), ('NullPointer', 1)]`, conforme au calcul à la main.

### Mesures sur 3 000 000 lignes (123 Mo, 887 353 erreurs valides), `local[2]`, 3 répétitions

Les 4 variantes donnent le **bon résultat** (vérité terrain) avant toute comparaison de temps.

| variante | essais (s) | médiane (s) |
|---|---|---|
| reduceByKey | 3,52 · 4,08 · 3,21 | 3,52 |
| groupByKey | 3,42 · 3,37 · 3,27 | 3,37 |
| sortBy + collect | 4,63 · 5,16 · 4,66 | 4,66 |
| takeOrdered | 3,42 · 3,39 · 6,26 | 3,42 |

- **`reduceByKey` contre `groupByKey` : écart non mesurable** ici (8 clés, une machine, pas de réseau). L'avantage de `reduceByKey` est théorique : il déplace des sommes partielles au lieu de toutes les valeurs.
- **`takeOrdered` plus rapide que `sortBy` + `collect`** d'environ 1,2 s en médiane, avec un essai aberrant à 6,26 s non expliqué.

### Cache et checkpoint (lineage observé)
- `cache()` : le lineage reste identique, avec `CachedPartitions: 4; MemorySize: 391.0 B` (RDD mis en cache après `reduceByKey`, donc très petit). Niveau par défaut d'un RDD PySpark : `Memory Serialized 1x Replicated`.
- `checkpoint()` : après l'action, `isCheckpointed = True` et le lineage se réduit à un `ReliableCheckpointRDD` (plus de lecture du fichier ni de shuffle dans le lineage).
- **Piège rencontré** : appelé *après* une première action, `checkpoint()` n'a rien fait (`isCheckpointed = False`). Il faut le déclarer **avant** la première action, avec `cache()` pour éviter un recalcul à l'écriture.
- Avec une seule action (code fourni), ni cache ni checkpoint n'est nécessaire.

---

## Tests (`pytest`, 11 tests)
Types après validation, comptes et motifs de rejet, bornes du filtre 2024, totaux de référence, fichier sans ligne valide, extraction des types de logs (lignes pièges et corrompues), documentation du bug du code fourni, égalités dans le tri. Les tests ont été **vérifiés utiles** : modifier une borne de date fait échouer 2 d'entre eux.

## Limites
- Toutes les mesures : **une machine, `local[2]`, 3 répétitions**, médianes uniquement. Ce sont des ordres de grandeur, pas des lois générales.
- Pas de vrai réseau : l'avantage de `reduceByKey` et le coût réel des shuffles ne se voient pas ici.
- `PushedFilters` vide pour l'exercice 1 : non étudié plus loin.
- Plusieurs explications sont des hypothèses cohérentes avec les mesures, non vérifiées directement (signalées dans le texte).

## Pistes d'amélioration
- Exécuter sur un cluster (Docker Compose ou cloud) en changeant seulement `SPARK_MASTER`, avec des données partagées.
- Lire le volume de *Shuffle Write* dans la Spark UI pour `reduceByKey` contre `groupByKey`.
- Convertir les dates avant le filtre pour tester un éventuel *pushdown*, ou passer à un format colonnaire (Parquet).
- Plus de répétitions et affichage des min/max.

## Auteure
Divine NOMBO – TSAI Big Data, OFPPT CMC Casablanca-Settat.
