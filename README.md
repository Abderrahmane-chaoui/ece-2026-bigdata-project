# Big Data project – Road accidents in Paris (2024)

**Authors**: CHAOUI Abderrahmane – CHUVATIN Daniyl (ECE, Big Data 2026, group Gr05)

**Prerequisites**: Onyxia `vscode-pyspark` service with the Kubernetes admin role (`kubectl auth can-i create jobs` → `yes`), personal S3 bucket `user-<onyxia-id>` (ours: `user-a-chaoui-ece`), `uv`, `aws` CLI, `duckdb` (all in the image), outbound Internet access from the cluster (data.gouv.fr API).

**Dataset**: *Bases de données annuelles des accidents corporels de la circulation routière (BAAC)* ("annual databases of road injury accidents"), 2024 files `caract`, `lieux`, `vehicules`, `usagers` – ONISR / French Ministry of the Interior – <https://www.data.gouv.fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025> – Licence Ouverte / Open Licence (fr-lo) – downloaded on 2026-11-30 – **2.05 MB** (2,049,666 bytes). The official tabular API of data.gouv.fr returns only the accidents of Paris (`dep=75`): 4,191 accidents, 6,865 roads, 7,093 vehicles, 9,132 persons. One national year weighs ≈ 34 MB, above the 5 MB limit. Row counts, sizes and sha256 are in `bronze/manifest.json`.

**Problem statement**: In Paris in 2024, which travel modes concentrate the people killed or hospitalised in road accidents, at what time of day and in which arrondissements? The pipeline computes a severity rate per mode (killed + hospitalised / people involved). The result is verifiable: the totals must match the official 2024 report of the City of Paris (4,191 accidents, 31 killed, 402 hospitalised).

**S3 paths** (bucket `user-a-chaoui-ece`, prefix `accidents/`):

| Layer | Path | Content |
|---|---|---|
| Bronze (raw) | `s3://user-a-chaoui-ece/accidents/bronze/` | `caract.csv`, `lieux.csv`, `vehicules.csv`, `usagers.csv`, `manifest.json` |
| Silver | `s3://user-a-chaoui-ece/accidents/silver/` | `caract`, `lieux`, `vehicules`, `usagers`, `usagers_enrichis` (`.parquet`) |
| Gold | `s3://user-a-chaoui-ece/accidents/gold/` | `victimes_par_mode`, `tbh_par_tranche_horaire`, `accidents_par_arrondissement` (`.parquet`) |

**Reproduction** (terminal of the Onyxia service):

```bash
git clone https://github.com/Abderrahmane-chaoui/ece-2026-bigdata-project.git && cd ece-2026-bigdata-project
uv sync                                    # dbt-duckdb + duckdb
# AWS "default" profile from the Onyxia variables (lost when the service restarts)
for k in aws_access_key_id aws_secret_access_key aws_session_token; do aws configure set $k "$(printenv ${k^^})" --profile default; done
aws configure set endpoint_url "https://$AWS_S3_ENDPOINT" --profile default; aws configure set region "$AWS_DEFAULT_REGION" --profile default
bash src/run_pipeline.sh                   # 1. K8s Job -> bronze  2. dbt build -> silver/gold  3. verification
```

Each step is idempotent and can be run alone:

1. `bash src/run_pipeline.sh ingest` – creates the `ingest-script` and `s3-config` ConfigMaps and the `s3-credentials` Secret, then runs `k8s/job-ingest-bronze.yaml` (Python init container downloads, AWS CLI container uploads to `bronze/`). Follow-up: `kubectl get job ingest-bronze`, `kubectl logs job/ingest-bronze -c download`.
2. `bash src/run_pipeline.sh transform` – `dbt build` in `src/dbt_accidents` (seeds, silver and gold models written as Parquet on S3, 43 tests). Requires `LAKE_ROOT=s3://$KUBERNETES_NAMESPACE/accidents` (set by the script).
3. `bash src/run_pipeline.sh verify` – independent recomputation in plain Python on the raw CSV (`src/verify/verify_results.py`) compared with the gold tables and the official figures; exit code 1 on any mismatch.
4. Report measurements: `BUCKET=$KUBERNETES_NAMESPACE python3 src/benchmark/bench_duckdb_vs_spark.py --runs 5` (system Python of the image: PySpark + S3A jars), `duckdb -c ".read src/benchmark/scale_x100.sql"`; data quality: `src/verify/data_quality_report.sql`; night-time share of KSI per mode: `uv run dbt compile --select part_de_nuit_par_mode` in `src/dbt_accidents`, then run the compiled SQL with `duckdb`.
5. Unit tests of the verification script (no S3 needed): `python3 -m unittest discover -s src/verify -v`.

**Restart on failure**: `ExpiredToken` / `InvalidAccessKeyId` → restart the Onyxia service (temporary tokens), recreate the AWS profile, rerun the step; failed Job → `kubectl describe job ingest-bronze`, then rerun `ingest` (the Job is deleted and recreated); one dbt model → `uv run dbt build --select <model>+`. Execution traces: `evidence/logs/`; screenshots: `evidence/01_…` to `evidence/10_…`.

Layout: `src/` (ingestion, dbt project and analyses, verification and its unit tests, benchmarks, orchestration) · `k8s/` (Job manifest) · `evidence/` (screenshots and logs).
