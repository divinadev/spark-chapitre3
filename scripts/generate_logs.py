"""Génère un gros fichier de logs reproductible + la vérité terrain."""
import argparse
import json
import random
from datetime import datetime, timedelta

TYPES = ["DiskFull", "Timeout", "NullPointer", "AuthFailed",
         "OutOfMemory", "NetworkDown", "DbLocked", "ConfigMissing"]
POIDS = [40, 25, 12, 8, 6, 4, 3, 2]
INFO = ["JobStarted", "JobFinished", "CacheWarmed", "HealthCheckOK",
        "no ERROR found in last check"]
WARN = ["SlowQuery", "RetryScheduled", "HighLatency"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=3_000_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default="data/generated/logs_gros.txt")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    t = datetime(2024, 1, 1)
    attendu = {}

    with open(args.out, "w", encoding="utf-8") as f:
        for _ in range(args.n):
            t += timedelta(seconds=rng.randint(0, 3))
            ts = t.isoformat(sep=" ")
            r = rng.random()
            if r < 0.005:
                f.write("### ligne corrompue ###\n")
            elif r < 0.30:
                typ = rng.choices(TYPES, POIDS)[0]
                attendu[typ] = attendu.get(typ, 0) + 1
                f.write(f"{ts} ERROR: {typ} on node-{rng.randint(1, 20)}\n")
            elif r < 0.45:
                f.write(f"{ts} WARN: {rng.choice(WARN)}\n")
            else:
                f.write(f"{ts} INFO: {rng.choice(INFO)}\n")

    with open("data/generated/logs_attendu.json", "w", encoding="utf-8") as f:
        json.dump({"attendu": attendu, "lignes_total": args.n}, f, indent=2, sort_keys=True)
    print(f"{args.n} lignes écrites ; erreurs valides attendues : {sum(attendu.values())}")


if __name__ == "__main__":
    main()
