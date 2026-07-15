from dataclasses import dataclass

from fs_core.products.definitions.feature_spec import FeatureSpec


@dataclass(frozen=True)
class ExecutionPlan:
    """
    Represents one aggregation execution.

    All FeatureSpecs in a plan can be computed with a single
    groupBy(...).agg(...).
    """

    window: int

    features: list[FeatureSpec]
