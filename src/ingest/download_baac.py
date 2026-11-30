"""Download the raw BAAC 2024 extract for one departement from the data.gouv.fr tabular API.

Bronze ingestion step of the pipeline. Standard library only, so it runs in a plain
`python:3.13-slim` container (Kubernetes Job, see k8s/job-ingest-bronze.yaml).

The official national files weigh ~34 MB per year. The project keeps the raw data between
1 and 5 MB by asking the official API (same files, same columns) for the accidents of one
departement only:

  1. caract   : filtered server side on `dep` (dep__exact=75)
  2. lieux, vehicules, usagers : filtered on the accident ids found in step 1
     (Num_Acc__in=..., batches of BATCH ids to keep URLs short)

The CSV returned by the API is written as is: no cleaning happens here (bronze = raw).
A manifest.json records the source URLs, row counts, sizes, sha256 and download time.

Usage:
  python download_baac.py --dep 75 --out /data
"""

import argparse
import csv
import hashlib
import json
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

API = "https://tabular-api.data.gouv.fr/api/resources/{rid}/data/csv/?{query}"
DATASET_URL = (
    "https://www.data.gouv.fr/datasets/"
    "bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025"
)
# Resource ids of the 2024 files ("Caract_2024.csv", "Lieux_2024.csv", ...)
RESOURCES = {
    "caract": "83f0fb0e-e0ef-47fe-93dd-9aaee851674a",
    "lieux": "228b3cda-fdfb-4677-bd54-ab2107028d2d",
    "vehicules": "fd30513c-6b11-4a56-b6dc-5ac87728794b",
    "usagers": "f57b1f58-386d-4048-8f78-2ebe435df868",
}
BATCH = 200


def fetch(url: str, retries: int = 4) -> str:
    """GET with exponential backoff, the API is rate limited."""
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(url, timeout=60) as resp:
                return resp.read().decode("utf-8")
        except Exception as exc:  # noqa: BLE001 - retry on any network error
            if attempt == retries - 1:
                raise
            wait = 2**attempt
            print(f"  retry in {wait}s after error: {exc}")
            time.sleep(wait)
    raise RuntimeError("unreachable")


def split(text: str) -> tuple[str, list[str]]:
    lines = text.strip("\n").split("\n")
    return lines[0], lines[1:]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dep", default="75", help="departement code (default 75, Paris)")
    parser.add_argument("--out", default="data/bronze", help="output directory")
    args = parser.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    manifest = {
        "dataset": "Bases de donnees annuelles des accidents corporels de la circulation routiere (BAAC)",
        "dataset_url": DATASET_URL,
        "license": "Licence Ouverte / Open Licence (fr-lo)",
        "producer": "ONISR - Ministere de l'Interieur",
        "year": 2024,
        "dep": args.dep,
        "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "files": {},
    }

    # 1. caract, filtered on the departement by the API
    query = urllib.parse.urlencode({"dep__exact": args.dep})
    url = API.format(rid=RESOURCES["caract"], query=query)
    print(f"caract    <- {url}")
    header, rows = split(fetch(url))
    texts = {"caract": (header, rows, [url])}
    id_pos = next(csv.reader([header])).index("Num_Acc")
    ids = [next(csv.reader([r]))[id_pos] for r in rows]
    print(f"  {len(ids)} accidents")

    # 2. other tables, filtered on the accident ids
    for name in ("lieux", "vehicules", "usagers"):
        all_rows, urls, header = [], [], None
        for i in range(0, len(ids), BATCH):
            query = "Num_Acc__in=" + ",".join(ids[i : i + BATCH])
            url = API.format(rid=RESOURCES[name], query=query)
            urls.append(url)
            h, r = split(fetch(url))
            header = header or h
            all_rows.extend(r)
        print(f"{name:9} <- {len(urls)} API calls, {len(all_rows)} rows")
        texts[name] = (header, all_rows, urls)

    total = 0
    for name, (header, rows, urls) in texts.items():
        data = (header + "\n" + "\n".join(rows) + "\n").encode("utf-8")
        path = out / f"{name}.csv"
        path.write_bytes(data)
        total += len(data)
        manifest["files"][name] = {
            "file": path.name,
            "resource_id": RESOURCES[name],
            "rows": len(rows),
            "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "api_calls": len(urls),
            "first_url": urls[0],
        }
    manifest["total_bytes"] = total
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False))
    print(f"total raw size: {total} bytes ({total / 1e6:.2f} MB)")
    if not 1_000_000 <= total <= 5_000_000:
        raise SystemExit("raw size outside the 1-5 MB range required by the project")


if __name__ == "__main__":
    main()
