from pyspark.sql import DataFrame, SparkSession

from fs_core.feature_engine import FeatureEngine
from fs_core.data_product_registry import DataProductRegistry

from fs_core.products.data_product.bank_statement.data_product import (
    BankStatementDataProduct,
)


class FeatureStore:
    """
    Public entry point of the Feature Store.
    """

    def __init__(
        self,
        spark: SparkSession,
    ):
        self.spark = spark

        self.registry = DataProductRegistry()

        self._register_builtin_products()

        self.engine = FeatureEngine(
            spark=spark,
            registry=self.registry,
        )

    # Registration

    def register_product(self, product):
        self.registry.register(product)

    def register_products(self, products):
        for product in products:
            self.register_product(product)

    def _register_builtin_products(self):
        """
        Register all builtin products.
        """
        self.registry.register(BankStatementDataProduct)

    def available_products(self) -> list[str]:
        """List all available products."""
        return self.registry.product_names()

    def available_features(
        self,
        product: str | None = None,
    ) -> list[str]:
        """List all available features for a given product."""
        return self.registry.list_features(product)

    # Development

    def calculate_for_spine(
        self,
        spine_df: DataFrame,
        feature_list: list[str] | None = None,
        products: list[str] | None = None,
        reprocessing: bool = False,
    ) -> DataFrame:
        """
        Development mode.

        Uses an existing Spine DataFrame.
        """

        return self.engine.run(
            spine_df=spine_df,
            feature_list=feature_list,
            products=products,
            reprocessing=reprocessing,
        )

    # Production

    def calculate_for_people(
        self,
        people_to_process: list[str],
        reference_date: str,
        feature_list: list[str] | None = None,
        products: list[str] | None = None,
        reprocessing: bool = False,
    ) -> DataFrame:
        """
        Production mode.

        FeatureEngine will internally build the Spine.
        """

        return self.engine.run(
            people_to_process=people_to_process,
            reference_date=reference_date,
            feature_list=feature_list,
            products=products,
            reprocessing=reprocessing,
        )
