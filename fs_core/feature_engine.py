from pyspark.sql import DataFrame, SparkSession

from fs_core.aggregation.engine.aggregation_engine import AggregationEngine
from fs_core.aggregation.derived_feature_engine import (
    DerivedFeatureEngine,
)
from fs_core.data_product_registry import DataProductRegistry
from fs_core.products.utils.feature_generator import FeatureGenerator
from fs_core.spine.spine_builder import SpineBuilder


class FeatureEngine:

    def __init__(
        self,
        spark: SparkSession,
        registry: DataProductRegistry,
    ):
        self.spark = spark
        self.registry = registry

        self.spine = SpineBuilder.initialize(spark)

        self.aggregation_engine = AggregationEngine()
        self.derived_engine = DerivedFeatureEngine()

    def run(
        self,
        spine_df: DataFrame | None = None,
        people_to_process=None,
        reference_date=None,
        products: list[str] | None = None,
        feature_list: list[str] | None = None,
        reprocessing: bool = False,
    ) -> DataFrame:

        spine = self.prepare_spine(
            spine_df,
            people_to_process,
            reference_date,
        )

        result = spine

        selected_products = self.registry.get_products(products)

        for product_class in selected_products:

            product = product_class()

            source_df = self.prepare_product(product)

            identity = product.identity()

            metrics = product.metrics()

            features = FeatureGenerator.generate(
                metrics=metrics,
                date_level=identity.date_level,
            )

            feature_df = self.calculate_product(
                source_df=source_df,
                spine_df=spine,
                metrics=metrics,
                features=features,
                identity=identity,
                feature_list=feature_list,
            )

            feature_df = self.derived_engine.compute(
                df=feature_df,
                metrics=metrics,
                date_level=identity.date_level,
            )

            result = self.merge_products(
                result,
                feature_df,
                identity,
            )

        return self.finalize(result)

    def prepare_spine(
        self,
        spine_df,
        people_to_process,
        reference_date,
    ) -> DataFrame:

        return self.spine.build(
            spine_df=spine_df,
            people_to_process=people_to_process,
            reference_date=reference_date,
        )

    def prepare_product(
        self,
        product,
    ) -> DataFrame:

        return product.prepare_source_data(self.spark)

    def calculate_product(
        self,
        source_df: DataFrame,
        spine_df: DataFrame,
        metrics,
        features,
        identity,
        feature_list,
    ) -> DataFrame:

        return self.aggregation_engine.compute(
            source_df=source_df,
            spine_df=spine_df,
            metrics=metrics,
            features=features,
            identity=identity,
            feature_list=feature_list,
        )

    def merge_products(
        self,
        result_df: DataFrame,
        feature_df: DataFrame,
        identity,
    ) -> DataFrame:

        return result_df.join(
            feature_df,
            on=[
                self.spine.id_column(identity.identity_level),
                self.spine.date_column(identity.date_level),
            ],
            how="left",
        )

    def finalize(
        self,
        df: DataFrame,
    ) -> DataFrame:

        return df
