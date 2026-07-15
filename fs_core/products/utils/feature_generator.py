from collections.abc import Iterable

from fs_core.products.utils.feature_name_builder import FeatureNameBuilder
from fs_core.products.definitions.feature_spec import FeatureSpec
from fs_core.products.definitions.metric_definition import MetricDefinition
from fs_core.spine.identity import DateLevel


class FeatureGenerator:
    """
    Generates FeatureSpec objects from MetricDefinitions.

    This class contains no Spark logic. It simply expands the
    declarative MetricDefinitions into executable FeatureSpecs.
    """

    @classmethod
    def generate(
        cls,
        metrics: list[MetricDefinition],
        date_level: DateLevel,
    ) -> list[FeatureSpec]:

        features: list[FeatureSpec] = []

        for metric in metrics:
            features.extend(
                cls.generate_metric(
                    metric=metric,
                    date_level=date_level,
                )
            )

        return features

    @classmethod
    def generate_metric(
        cls,
        metric: MetricDefinition,
        date_level: DateLevel,
    ) -> list[FeatureSpec]:

        features: list[FeatureSpec] = []

        aggregations = cls._normalize(metric.aggregations)
        windows = cls._normalize(metric.windows)

        for aggregation in aggregations:
            for window in windows:

                feature_name = FeatureNameBuilder.build(
                    metric_name=metric.name,
                    aggregation=aggregation,
                    window=window,
                    date_level=date_level,
                )

                features.append(
                    FeatureSpec(
                        name=feature_name,
                        metric_name=metric.name,
                        aggregation=aggregation,
                        window=window,
                        # dtype=metric.dtype,
                        # description=metric.description,
                    )
                )

        return features

    @staticmethod
    def _normalize(values: Iterable) -> list:
        """
        Removes duplicates while preserving declaration order.
        """

        seen = set()
        result = []

        for value in values:
            if value not in seen:
                seen.add(value)
                result.append(value)

        return result

    def list_features(
        self,
        product: str | None = None,
    ) -> list[str]:

        products = [self.get(product)] if product else self._products.values()

        features = []

        for product_cls in products:

            instance = product_cls()

            generated = FeatureGenerator.generate(
                metrics=instance.metrics(),
                date_level=instance.identity().date_level,
            )

            features.extend(feature.name for feature in generated)

        return sorted(features)
