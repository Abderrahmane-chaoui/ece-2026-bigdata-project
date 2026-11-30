"""Independent verification of the pipeline results.

Recomputes the key figures WITHOUT dbt and WITHOUT DuckDB SQL: plain Python `csv`
over the raw bronze files, with its own mode mapping, then compares them with
  1. the gold Parquet tables produced by dbt,
  2. the official figures published by the City of Paris (BAAC/ONISR, 2024 report):
     4 191 accidents, 31 killed, 402 hospitalised, 433 killed or hospitalised,
     69 cyclists killed or hospitalised.

Usage (bronze downloaded locally first, see README):
  python verify_results.py --bronze ./bronze --gold s3://<bucket>/accidents/gold
Exit code 1 if any check fails.
"""

import argparse
import csv
import sys
from collections import Counter, defaultdict
from pathlib import Path

OFFICIAL = {"accidents": 4191, "tues": 31, "hospitalises": 402, "tbh": 433, "velo_tbh": 69}
SOURCE = "https://cdn.paris.fr/paris/2025/12/11/paris_ra2024-securite-des-deplacements-6-pages-09-12-copie-YPz3.pdf"

# Independent re-implementation of the ref_catv seed, written from the BAAC documentation.
MODES = {
    "Velo": {1, 80}, "EDP": {50, 60},
    "2RM/3RM": {2, 30, 31, 32, 33, 34, 41, 42, 43},
    "VL/VU": {3, 7, 10}, "PL/TC": {13, 14, 15, 16, 17, 37, 38, 39, 40},
}


def digits(s: str) -> str:
    return "".join(ch for ch in s if ch.isdigit())


def read(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def mode_of(user: dict, catv_by_vehicle: dict) -> str:
    if user["catu"].strip() == "3":
        return "Pieton"
    catv = catv_by_vehicle.get(digits(user["id_vehicule"]))
    for mode, codes in MODES.items():
        if catv in codes:
            return mode
    return "Autre"


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bronze", required=True, help="folder with caract.csv, vehicules.csv, usagers.csv")
    p.add_argument("--gold", required=True, help="folder or s3:// prefix of the gold Parquet files")
    a = p.parse_args()
    bronze = Path(a.bronze)

    caract = read(bronze / "caract.csv")
    vehic = read(bronze / "vehicules.csv")
    users = read(bronze / "usagers.csv")
    catv_by_vehicle = {digits(v["id_vehicule"]): int(v["catv"]) for v in vehic}

    grav = Counter(u["grav"].strip() for u in users)
    per_mode = defaultdict(Counter)
    for u in users:
        per_mode[mode_of(u, catv_by_vehicle)][u["grav"].strip()] += 1

    mine = {
        "accidents": len({digits(c["Num_Acc"]) for c in caract}),
        "tues": grav["2"],
        "hospitalises": grav["3"],
        "tbh": grav["2"] + grav["3"],
        "velo_tbh": per_mode["Velo"]["2"] + per_mode["Velo"]["3"],
    }

    import duckdb  # only used to READ the gold Parquet produced by the pipeline

    gold = {
        r[0]: (r[1], r[2], r[3])
        for r in duckdb.sql(
            f"select mode_usager, usagers_impliques, tues, tues_ou_hospitalises "
            f"from read_parquet('{a.gold}/victimes_par_mode.parquet')"
        ).fetchall()
    }

    failures = 0
    print(f"{'check':42} {'python':>8} {'expected':>9}  result")
    for key, value in mine.items():
        ok = value == OFFICIAL[key]
        failures += not ok
        print(f"{'official ' + key:42} {value:>8} {OFFICIAL[key]:>9}  {'PASS' if ok else 'FAIL'}")
    for mode, c in sorted(per_mode.items()):
        expected = (sum(c.values()), c["2"], c["2"] + c["3"])
        got = gold.get(mode)
        ok = got == expected
        failures += not ok
        print(f"{'gold ' + mode + ' (usagers, tues, tbh)':42} {str(expected):>8} {str(got):>9}  {'PASS' if ok else 'FAIL'}")
    print(f"\nofficial source: {SOURCE}")
    print("ALL CHECKS PASSED" if not failures else f"{failures} CHECK(S) FAILED")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
