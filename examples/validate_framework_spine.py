from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))
# print(sys.path)
# print(ROOT)

from pyspark.sql import SparkSession

from fs_core.feature_store import FeatureStore

spark = SparkSession.builder.master("local[*]").appName("FeatureStore").getOrCreate()

# Input DataFrame
spine_df = spark.createDataFrame(
    [
        ("12345678901", "2026-01-15"),
        ("98765432100", "2026-01-15"),
        ("11122233344", "2026-01-15"),
    ],
    ["ccpf_cnpj_pssoa_coplt", "dreft_procs_orige"],
)

store = FeatureStore(spark)

print(store.available_products())

print(store.available_features("BankStatement"))

result = store.calculate_for_spine(
    spine_df=spine_df,
    feature_list=None,
    products=["BankStatement"],
    reprocessing=False,
)

print("result")
result.show(truncate=False)
