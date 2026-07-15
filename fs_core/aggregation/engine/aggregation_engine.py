from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


from fs_core.aggregation.functions.aggregation_functions import get_aggregation
from fs_core.aggregation.plan.execution_planner import ExecutionPlanner
from fs_core.aggregation.windowing.window_engine import WindowEngine
from fs_core.products.definitions.feature_spec import FeatureSpec
from fs_core.products.definitions.metric_definition import MetricDefinition
from fs_core.spine.identity import Identity
from fs_core.spine.spine_builder import SpineBuilder


class AggregationEngine:
    """
    Computes aggregation features for one DataProduct.

    Strategy

    1. Join source with Spine once.
    2. Persist joined dataframe.
    3. Execute one aggregation per window.
    4. Join every window result back to the Spine.
    """

    def compute(
        self,
        source_df: DataFrame,
        spine_df: DataFrame,
        metrics: list[MetricDefinition],
        features: list[FeatureSpec],
        identity: Identity,
        feature_list: list[str] | None = None,
    ) -> DataFrame:

        if feature_list is not None:
            features = [feature for feature in features if feature.name in feature_list]

        execution_plans = ExecutionPlanner.build(features)

        joined_df = self.join_spine(
            source_df=source_df,
            spine_df=spine_df,
            identity=identity,
        ).persist(StorageLevel.MEMORY_AND_DISK)

        result = spine_df

        metric_lookup = {metric.name: metric for metric in metrics}

        for plan in execution_plans:

            window_df = self.compute_window(
                joined_df=joined_df,
                window=plan.window,
                features=plan.features,
                metric_lookup=metric_lookup,
                identity=identity,
            )

            result = result.join(
                window_df,
                on=self.group_by_columns(identity),
                how="left",
            )

        joined_df.unpersist()

        result = self.finalize_product(
            df=result,
            identity=identity,
            features=features,
        )

        return result

    def join_spine(
        self,
        source_df,
        spine_df,
        identity,
    ):

        spine = SpineBuilder.instance()

        source_id = identity.id_column
        source_date = identity.date_column

        spine_id = spine.id_column(identity.identity_level)
        spine_date = spine.date_column(identity.date_level)

        joined = source_df.alias("src").join(
            spine_df.alias("sp"),
            (F.col(f"src.{source_id}") == F.col(f"sp.{spine_id}"))
            & (F.col(f"src.{source_date}") == F.col(f"sp.{spine_date}")),
            "inner",
        )

        metric_columns = [
            F.col(f"src.{c}")
            for c in source_df.columns
            if c not in {source_id, source_date}
        ]

        return joined.select(
            "sp.*",
            *metric_columns,
        )

    def compute_window(
        self,
        joined_df: DataFrame,
        window: int,
        features: list[FeatureSpec],
        metric_lookup: dict[str, MetricDefinition],
        identity: Identity,
    ) -> DataFrame:

        spine = SpineBuilder.instance()

        reference_date = spine.date_column(identity.date_level)

        condition = WindowEngine.build(
            business_date=identity.date_column,
            reference_date=reference_date,
            date_level=identity.date_level,
            window=window,
        )

        aggregations = []

        for feature in features:

            metric = metric_lookup[feature.metric_name]

            aggregation = get_aggregation(feature.aggregation)

            aggregations.append(aggregation(metric.source_column).alias(feature.name))

        return (
            joined_df.filter(condition)
            .groupBy(*self.group_by_columns(identity))
            .agg(*aggregations)
        )

    @staticmethod
    def group_by_columns(
        identity: Identity,
    ) -> list[str]:

        spine = SpineBuilder.instance()

        return [
            spine.id_column(identity.identity_level),
            spine.date_column(identity.date_level),
        ]

    def finalize_product(
        self,
        df,
        identity,
        features,
    ):

        return df.select(
            *self.group_by_columns(identity),
            *[f.name for f in features],
        )
