from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fs_core.products.utils.feature_name_builder import FeatureNameBuilder
from fs_core.spine.identity import DateLevel
from fs_core.products.definitions.metric_definition import (
    AggregationType,
    MetricDefinition,
)


class DerivedFeatureEngine:
    """
    Computes derived features after all aggregation features
    have been generated.
    """

    def compute(
        self,
        df: DataFrame,
        metrics: list[MetricDefinition],
        date_level: DateLevel,
    ) -> DataFrame:

        self.validate_dependencies(
            df,
            metrics,
            date_level,
        )

        for metric in metrics:

            if not metric.variation_pairs:
                continue

            df = self.compute_variations(
                df,
                metric,
                date_level,
            )

        return df

    def compute_variations(
        self,
        df: DataFrame,
        metric: MetricDefinition,
        date_level: DateLevel,
    ) -> DataFrame:
        """
        Computes relative variation features from AVG aggregation features.

        Formula:

            (current - previous) / max(abs(previous), 0.01)

        Returns values rounded to 2 decimal places.
        """

        if not metric.variation_pairs:
            return df

        variation_columns = []

        for current_window, previous_window in metric.variation_pairs:

            current_feature = FeatureNameBuilder.build(
                metric_name=metric.name,
                aggregation=AggregationType.AVG,
                window=current_window,
                date_level=date_level,
            )

            previous_feature = FeatureNameBuilder.build(
                metric_name=metric.name,
                aggregation=AggregationType.AVG,
                window=previous_window,
                date_level=date_level,
            )

            variation_feature = FeatureNameBuilder.build_variation(
                metric_name=metric.name,
                first_window=current_window,
                second_window=previous_window,
                date_level=date_level,
            )

            variation_columns.append(
                (
                    F.when(
                        F.col(current_feature).isNull()
                        | F.col(previous_feature).isNull(),
                        F.lit(None),
                    ).otherwise(
                        F.round(
                            F.try_divide(
                                F.col(current_feature) - F.col(previous_feature),
                                F.greatest(
                                    F.lit(0.01),
                                    F.abs(F.col(previous_feature)),
                                ),
                            ),
                            2,
                        )
                    )
                ).alias(variation_feature)
            )

        return df.select("*", *variation_columns)

    def validate_dependencies(
        self,
        df: DataFrame,
        metrics: list[MetricDefinition],
        date_level: DateLevel,
    ) -> None:
        """
        Ensures every AVG feature required by the variation exists.
        """

        missing = []

        columns = set(df.columns)

        for metric in metrics:

            for first_window, second_window in metric.variation_pairs:

                first_feature = FeatureNameBuilder.build(
                    metric_name=metric.name,
                    aggregation=AggregationType.AVG,
                    window=first_window,
                    date_level=date_level,
                )

                second_feature = FeatureNameBuilder.build(
                    metric_name=metric.name,
                    aggregation=AggregationType.AVG,
                    window=second_window,
                    date_level=date_level,
                )

                if first_feature not in columns:
                    missing.append(first_feature)

                if second_feature not in columns:
                    missing.append(second_feature)

        if missing:
            raise ValueError(
                "Missing aggregation features required for "
                f"derived features: {sorted(set(missing))}"
            )
