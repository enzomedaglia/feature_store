# not working
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))
# print(sys.path)
# print(ROOT)

from pyspark.sql import SparkSession

from fs_core.feature_store import FeatureStore

spark = SparkSession.builder.master("local[*]").appName("FeatureStore").getOrCreate()

store = FeatureStore(spark)

print(store.available_products())

print(store.available_features("BankStatement"))

result = store.calculate_for_people(
    people_to_process=None,
    reference_date="2026-01-15",
    feature_list=None,
    products=["BankStatement"],
    reprocessing=False,
)

print("result")
result.show(truncate=False)
