from collections import defaultdict

from fs_core.aggregation.plan.execution_plan import ExecutionPlan
from fs_core.products.definitions.feature_spec import FeatureSpec


class ExecutionPlanner:
    """
    Groups FeatureSpecs into efficient execution plans.
    """

    @classmethod
    def build(
        cls,
        features: list[FeatureSpec],
    ) -> list[ExecutionPlan]:

        grouped = defaultdict(list)

        for feature in features:
            grouped[feature.window].append(feature)

        return [
            ExecutionPlan(
                window=window,
                features=window_features,
            )
            for window, window_features in sorted(grouped.items())
        ]
