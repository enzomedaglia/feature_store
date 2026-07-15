from dataclasses import dataclass

from pyspark.sql import types as T

from fs_core.products.definitions.metric_definition import AggregationType


@dataclass(frozen=True)
class FeatureSpec:
    """
    Represents a single generated feature.

    Example:
        plim_utilzd_med_tres_per_anter
    """

    name: str

    metric_name: str

    aggregation: AggregationType

    window: int

    # dtype: T.DataType

    description: str | None = None
