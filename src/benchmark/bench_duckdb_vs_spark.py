"""Measurements used to justify the technical choices of the report.

Same computation in both engines: read the 3 bronze CSV files from S3, join
usagers -> vehicules, map the travel mode and aggregate killed / hospitalised per mode
(= gold_victimes_par_mode). Each engine runs it RUNS times, the first run includes the
engine start-up (cold), the median of the others is the warm time.

Also compares the bronze CSV and silver Parquet sizes on S3.

Usage on the Onyxia vscode-pyspark service:
  export BUCKET="$KUBERNETES_NAMESPACE"
  uv run python src/benchmark/bench_duckdb_vs_spark.py --runs 5 | tee evidence/benchmark.txt
"""

import argparse
import os
import statistics
import subprocess
import time

MODE_SQL = """
case when u.catu = '3' then 'Pieton'
     when v.catv in ('1','80') then 'Velo'
     when v.catv in ('50','60') then 'EDP'
     when v.catv in ('2','30','31','32','33','34','41','42','43') then '2RM/3RM'
     when v.catv in ('3','7','10') then 'VL/VU'
     when v.catv in ('13','14','15','16','17','37','38','39','40') then 'PL/TC'
     else 'Autre' end
"""
# {G}: DuckDB replaces only the first match unless the 'g' flag is given, Spark replaces all.
QUERY = """
select {MODE} as mode_usager,
       count(*) as usagers,
       sum(case when trim(u.grav) = '2' then 1 else 0 end) as tues,
       sum(case when trim(u.grav) in ('2','3') then 1 else 0 end) as tbh
from usagers u
left join vehicules v on regexp_replace(u.id_vehicule, '[^0-9]', ''{G}) = regexp_replace(v.id_vehicule, '[^0-9]', ''{G})
group by 1 order by tbh desc
"""


def a_cores() -> int:
    """CPUs granted to the container (cgroup v2 cpu.max), not the node's os.cpu_count().
    local[*] on Onyxia started 24 threads for 2 CPUs and froze the VSCode service."""
    try:
        quota, period = open("/sys/fs/cgroup/cpu.max").read().split()
        return max(1, int(quota) // int(period))
    except (OSError, ValueError):
        return os.cpu_count() or 1


def bench_duckdb(bucket: str, runs: int) -> list[float]:
    import duckdb

    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        con = duckdb.connect()
        for t in ("usagers", "vehicules"):
            con.execute(
                f"create view {t} as select * from read_csv("
                f"'s3://{bucket}/accidents/bronze/{t}.csv', header=true, all_varchar=true)"
            )
        rows = con.execute(QUERY.format(MODE=MODE_SQL, G=", 'g'")).fetchall()
        con.close()
        times.append(time.perf_counter() - t0)
    print("duckdb result:", rows)
    return times


def bench_spark(bucket: str, runs: int) -> list[float]:
    from pyspark.sql import SparkSession

    times = []
    t0 = time.perf_counter()
    spark = (
        SparkSession.builder.appName("bench-accidents").master(f"local[{a_cores()}]")
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    startup = time.perf_counter() - t0
    for i in range(runs):
        t0 = time.perf_counter()
        for t in ("usagers", "vehicules"):
            spark.read.csv(f"s3a://{bucket}/accidents/bronze/{t}.csv", header=True).createOrReplaceTempView(t)
        rows = spark.sql(QUERY.format(MODE=MODE_SQL, G="")).collect()
        times.append(time.perf_counter() - t0 + (startup if i == 0 else 0))
    print("spark result:", [tuple(r) for r in rows])
    spark.stop()
    return times


def s3_size(prefix: str) -> str:
    out = subprocess.run(
        ["aws", "s3", "ls", prefix, "--recursive", "--summarize", "--profile", "default"],
        capture_output=True, text=True,
    ).stdout
    return " | ".join(line.strip() for line in out.splitlines() if "Total" in line)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--runs", type=int, default=5)
    a = p.parse_args()
    bucket = os.environ["BUCKET"]

    print(f"bucket={bucket} runs={a.runs} container_cpus={a_cores()}", flush=True)
    results = {"duckdb": bench_duckdb(bucket, a.runs), "spark": bench_spark(bucket, a.runs)}
    print(f"\n{'engine':8} {'cold (s)':>9} {'warm median (s)':>16}")
    for engine, t in results.items():
        print(f"{engine:8} {t[0]:9.2f} {statistics.median(t[1:]):16.2f}")
    print("\nbronze CSV  :", s3_size(f"s3://{bucket}/accidents/bronze/"))
    print("silver parq.:", s3_size(f"s3://{bucket}/accidents/silver/"))
    print("gold parq.  :", s3_size(f"s3://{bucket}/accidents/gold/"))


if __name__ == "__main__":
    main()
