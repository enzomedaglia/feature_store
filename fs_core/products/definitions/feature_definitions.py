from fs_core.products.utils.feature_name_builder import FeatureNameBuilder
from fs_core.products.definitions.feature_spec import FeatureSpec
from fs_core.spine.identity import DateLevel
from fs_core.products.definitions.metric_definition import (
    AggregationType,
    MetricDefinition,
)


class FeatureGenerator:
    """
    Expands MetricDefinitions into FeatureSpecs.
    """

    @classmethod
    def generate(
        cls,
        metrics: list[MetricDefinition],
        date_level: DateLevel,
    ) -> list[FeatureSpec]:

        features: list[FeatureSpec] = []

        feature_names: set[str] = set()

        for metric in metrics:

            FeatureNameBuilder.validate_windows(
                metric.windows,
                date_level,
            )

            if metric.generate_base_feature:

                feature = cls._generate_base_feature(
                    metric,
                )

                cls._add_feature(
                    features,
                    feature_names,
                    feature,
                )

            for aggregation in metric.aggregations:

                for window in metric.windows:

                    feature = cls._generate_feature(
                        metric,
                        aggregation,
                        window,
                        date_level,
                    )

                    cls._add_feature(
                        features,
                        feature_names,
                        feature,
                    )

        return features

    @classmethod
    def generate_variations(
        cls,
        metrics: list[MetricDefinition],
        date_level: DateLevel,
    ) -> list[FeatureSpec]:

        features: list[FeatureSpec] = []

        feature_names: set[str] = set()

        for metric in metrics:

            for first_window, second_window in metric.variation_pairs:

                feature = cls._generate_variation(
                    metric,
                    first_window,
                    second_window,
                    date_level,
                )

                cls._add_feature(
                    features,
                    feature_names,
                    feature,
                )

        return features

    @staticmethod
    def _generate_feature(
        metric: MetricDefinition,
        aggregation: AggregationType,
        window: int,
        date_level: DateLevel,
    ) -> FeatureSpec:

        return FeatureSpec(
            name=FeatureNameBuilder.build(
                metric_name=metric.name,
                aggregation=aggregation,
                window=window,
                date_level=date_level,
            ),
            metric_name=metric.name,
            aggregation=aggregation,
            window=window,
            dtype=metric.dtype,
            description=metric.description,
        )

    @staticmethod
    def _generate_base_feature(
        metric: MetricDefinition,
    ) -> FeatureSpec:

        return FeatureSpec(
            name=FeatureNameBuilder.build_base(
                metric.name,
            ),
            metric_name=metric.name,
            aggregation=None,
            window=0,
            dtype=metric.dtype,
            description=metric.description,
        )

    @staticmethod
    def _generate_variation(
        metric: MetricDefinition,
        first_window: int,
        second_window: int,
        date_level: DateLevel,
    ) -> FeatureSpec:

        return FeatureSpec(
            name=FeatureNameBuilder.build_variation(
                metric.name,
                first_window,
                second_window,
                date_level,
            ),
            metric_name=metric.name,
            aggregation=None,
            window=0,
            dtype=metric.dtype,
            description=metric.description,
        )

    @staticmethod
    def _add_feature(
        features: list[FeatureSpec],
        feature_names: set[str],
        feature: FeatureSpec,
    ) -> None:

        if feature.name in feature_names:
            raise ValueError(f"Duplicate feature generated: '{feature.name}'.")

        feature_names.add(feature.name)

        features.append(feature)
