import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from corporate_account import build_corporate_account
from corporate_info import build_corporate_info
from corporate_payments import build_corporate_payments
from utils.functions import SCHEMA_BANK_HDFS


BUILDERS = {
    "corporate_account": build_corporate_account,
    "corporate_info": build_corporate_info,
    "corporate_payments": build_corporate_payments,
}


def compare(actual: DataFrame, reference: DataFrame, sample_size: int) -> bool:
    # Spark exceptAll compares columns by position, so align them by name first.
    actual_names = {name.lower(): name for name in actual.columns}
    reference_names = {name.lower(): name for name in reference.columns}
    missing = sorted(reference_names.keys() - actual_names.keys())
    extra = sorted(actual_names.keys() - reference_names.keys())
    if missing:
        print("Missing from PySpark:", ", ".join(reference_names[name] for name in missing))
    if extra:
        print("Only in PySpark:", ", ".join(actual_names[name] for name in extra))

    common = [name for name in reference_names if name in actual_names]
    actual_count, reference_count = actual.count(), reference.count()
    print(f"Rows: PySpark={actual_count}, Scala={reference_count}")
    if not common:
        return False

    def show_difference(left: DataFrame, right: DataFrame, label: str) -> int:
        difference = left.exceptAll(right).persist()
        try:
            count = difference.count()
            print(f"{label}: {count}")
            if count and sample_size:
                difference.show(sample_size, truncate=False)
            return count
        finally:
            difference.unpersist()

    actual = actual.select(*[actual_names[name] for name in common])
    reference = reference.select(*[reference_names[name] for name in common])
    if missing or extra:
        print("Row differences below use the shared columns.")
    actual_only = show_difference(actual, reference, "Rows only in PySpark")
    reference_only = show_difference(reference, actual, "Rows only in Scala")
    return (
        not missing
        and not extra
        and actual_count == reference_count
        and actual_only == 0
        and reference_only == 0
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Compare PySpark showcases with Scala Parquet outputs.")
    parser.add_argument("--source-dir", default=SCHEMA_BANK_HDFS)
    parser.add_argument("--reference-dir", type=Path, default=Path("C:/task_1/src/resources"))
    parser.add_argument("--showcase", choices=BUILDERS, help="Compare one showcase (default: all three).")
    parser.add_argument("--sample-size", type=int, default=5)
    parser.add_argument("--counts-only", action="store_true", help="Compare row counts only.")
    args = parser.parse_args()
    if args.sample_size < 0:
        parser.error("--sample-size must be nonnegative")

    spark = SparkSession.builder.appName("compare-showcases").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        matches = []
        for name in ([args.showcase] if args.showcase else BUILDERS):
            print(f"\n{name}", flush=True)
            actual = BUILDERS[name](spark, args.source_dir)
            if name == "corporate_info":
                actual = actual.withColumnRenamed("TotalAmount", "TotalAmt")
            reference = spark.read.parquet(str(args.reference_dir / f"_{name}_"))
            if args.counts_only:
                actual_count, reference_count = actual.count(), reference.count()
                print(f"Rows: PySpark={actual_count}, Scala={reference_count}")
                matches.append(actual_count == reference_count)
                print("ROW COUNT MATCH" if matches[-1] else "ROW COUNT DIFFERS")
            else:
                matches.append(compare(actual, reference, args.sample_size))
                print("MATCH" if matches[-1] else "DIFFER")
        return 0 if all(matches) else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
