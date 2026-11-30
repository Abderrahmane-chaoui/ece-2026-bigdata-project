# Big Data project – Accidents de la route à Paris (2024)

**Auteurs** : CHAOUI Abderrahmane – CHUVATIN Daniyl (ECE, Big Data 2026)

**Prérequis** : service Onyxia `vscode-pyspark` avec le rôle Kubernetes admin (`kubectl auth can-i create jobs` → `yes`), bucket S3 personnel `user-<identifiant>` (le nôtre : `user-a-chaoui-ece`), `uv`, `aws` CLI (inclus dans l'image). Accès Internet sortant depuis le cluster (API data.gouv.fr).

**Dataset** : *Bases de données annuelles des accidents corporels de la circulation routière (BAAC)*, fichiers 2024 `caract`, `lieux`, `vehicules`, `usagers` – ONISR / ministère de l'Intérieur – <https://www.data.gouv.fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025> – Licence Ouverte / Open Licence (fr-lo). Extrait officiel téléchargé via l'API tabulaire data.gouv.fr, filtré sur Paris (`dep=75`) : 4 191 accidents, 6 865 lieux, 7 093 véhicules, 9 132 usagers, **2,05 Mo** (le fichier national d'une année fait ~34 Mo). Téléchargé le 30/11/2026 (date exacte, tailles et sha256 dans `bronze/manifest.json`).

**Problématique** : À Paris en 2024, quels modes de déplacement concentrent les tués et blessés hospitalisés, à quels moments de la journée et dans quels arrondissements ? Le pipeline produit un taux de gravité par mode (tués + hospitalisés / usagers impliqués). Le résultat est vérifiable : les totaux doivent égaler le bilan officiel de la Ville de Paris (4 191 accidents, 31 tués, 402 hospitalisés).

**Chemins S3** (bucket `user-a-chaoui-ece`, préfixe `accidents/`) :

| Couche | Chemin | Contenu |
|---|---|---|
| Bronze (brut) | `s3://user-a-chaoui-ece/accidents/bronze/` | `caract.csv`, `lieux.csv`, `vehicules.csv`, `usagers.csv`, `manifest.json` |
| Silver | `s3://user-a-chaoui-ece/accidents/silver/` | `caract`, `lieux`, `vehicules`, `usagers`, `usagers_enrichis` (`.parquet`) |
| Gold | `s3://user-a-chaoui-ece/accidents/gold/` | `victimes_par_mode`, `tbh_par_tranche_horaire`, `accidents_par_arrondissement` (`.parquet`) |

**Reproduction** (terminal du service Onyxia) :

```bash
git clone https://github.com/Abderrahmane-chaoui/ece-2026-bigdata-project.git && cd ece-2026-bigdata-project
uv sync                                   # dbt-duckdb + duckdb
# profil AWS "default" à partir des variables Onyxia (absent après un redémarrage du service)
for k in aws_access_key_id aws_secret_access_key aws_session_token; do aws configure set $k "$(printenv ${k^^})" --profile default; done
aws configure set endpoint_url "https://$AWS_S3_ENDPOINT" --profile default; aws configure set region "$AWS_DEFAULT_REGION" --profile default
bash src/run_pipeline.sh                  # 1. Job K8s -> bronze  2. dbt build -> silver/gold  3. vérification
```

Étapes séparées (chacune est idempotente et peut être relancée seule) :

1. `bash src/run_pipeline.sh ingest` – crée la ConfigMap du script, la ConfigMap `s3-config` et le Secret `s3-credentials`, puis lance `k8s/job-ingest-bronze.yaml` (init container Python : téléchargement ; container AWS CLI : dépôt dans `bronze/`). Suivi : `kubectl get job ingest-bronze`, `kubectl logs job/ingest-bronze -c download`.
2. `bash src/run_pipeline.sh transform` – `dbt build` dans `src/dbt_accidents` (seeds, modèles silver/gold écrits en Parquet sur S3, 30+ tests). Variable requise : `LAKE_ROOT=s3://$KUBERNETES_NAMESPACE/accidents`.
3. `bash src/run_pipeline.sh verify` – recalcul indépendant en Python pur sur les CSV bruts (`src/verify/verify_results.py`) comparé aux tables gold et au bilan officiel ; code retour 1 en cas d'écart.
4. Mesures du rapport : `BUCKET=$KUBERNETES_NAMESPACE python3 src/benchmark/bench_duckdb_vs_spark.py --runs 5` (Python système de l'image, PySpark + jars S3A inclus) et `duckdb -c ".read src/benchmark/scale_x100.sql"` ; qualité : `src/verify/data_quality_report.sql`.

**Reprise en cas d'erreur** : `ExpiredToken` / `InvalidAccessKeyId` → redémarrer le service Onyxia (jetons temporaires) puis relancer l'étape ; Job en échec → `kubectl describe job ingest-bronze`, puis relancer `ingest` (le Job est supprimé et recréé) ; un modèle dbt seul → `uv run dbt build --select <modèle>+`. Les traces sont écrites dans `evidence/logs/` (non versionnées), les captures dans `evidence/` (numérotées `01_…` à `10_…`).

Arborescence : `src/` (ingestion, dbt, vérification, benchmark, orchestration) · `k8s/` (Job) · `evidence/` (captures et traces).
