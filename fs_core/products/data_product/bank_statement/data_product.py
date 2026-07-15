from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as t

from fs_core.products.data_product.data_product import DataProduct
from fs_core.spine.identity import (
    Identity,
    IdentityLevel,
    DateLevel,
)

from fs_core.products.definitions.metric_definition import (
    AggregationType,
    MetricDefinition,
)
from fs_core.products.definitions.output_schema import OutputFeature
from fs_core.spine.spine_builder import SpineBuilder


class BankStatementDataProduct(DataProduct):

    NAME = "BankStatement"
    VERSION = "1.0"
    DESCRIPTION = "Bank Statement Data Product"

    @property
    def name(self) -> str:
        return self.NAME

    @property
    def version(self) -> str:
        return self.VERSION

    @property
    def description(self) -> str:
        return self.DESCRIPTION

    def identity(self) -> Identity:

        return Identity(
            id_column="ccpf_cnpj_pssoa_coplt",
            identity_level=IdentityLevel.FULL,
            date_column="dt_lcto",
            date_level=DateLevel.DATE,
            person_type_column="ctpo_pssoa",
        )

    def prepare_source_data(
        self,
        spark: SparkSession,
    ) -> DataFrame:
        """
        Reads and prepares the EXTRATO source.

        Responsibilities:
            - Read source tables.
            - Join auxiliary tables if necessary.
            - Filter invalid records.
            - Normalize source columns.
            - Return one row per customer/business period.

        Do NOT perform:
            - Window aggregations.
            - Feature generation.
            - Derived features.
        """
        # Use the singleton instance of SpineBuilder managed by the FeatureEngine/FeatureStore context.
        spine_builder = SpineBuilder.instance()
        spine_df = spine_builder.population()

        bank_df = spark.createDataFrame(
            [
                ("12345678901", "2026-01-13", 100, 20),
                ("12345678901", "2026-01-14", 200, 30),
                ("12345678901", "2026-01-15", 300, 50),
                ("98765432100", "2026-01-14", 50, 5),
                ("98765432100", "2026-01-15", 60, 10),
                ("11122233344", "2026-01-15", 500, 100),
            ],
            ["ccpf_cnpj_pssoa_coplt", "dt_lcto", "deposit", "withdraw"],
        )

        bank_join_spine_df = bank_df.join(
            spine_df, on="ccpf_cnpj_pssoa_coplt", how="left"
        )

        return bank_join_spine_df

    def metrics(self) -> list[MetricDefinition]:

        return [
            MetricDefinition(
                name="deposit",
                source_column="deposit",
                # dtype=t.DecimalType(18, 2),
                # description="transaction amount",
                aggregations=[
                    AggregationType.SUM,
                ],
                windows=[
                    7,
                    30,
                ],
                # variation_pairs=[
                #     (1, 3),
                #     (3, 6),
                #     (6, 12),
                # ],
            ),
        ]

    def output_schema(self) -> list[OutputFeature]:
        """
        Optional schema validation for the generated features.
        """
        return [
            OutputFeature(
                name="transaction_amount_base",
                dtype=t.DecimalType(18, 2),
                description="transaction amount base",
            ),
            OutputFeature(
                name="transaction_amount_tot_um_per_anter",
                dtype=t.DecimalType(18, 2),
                description="transaction amount total um mes anterior",
            ),
            OutputFeature(
                name="transaction_amount_med_tres_per_anter",
                dtype=t.DecimalType(18, 2),
                description="transaction amount media tres mes anterior",
            ),
            OutputFeature(
                name="transaction_amount_um_mes_tres_mes",
                dtype=t.DecimalType(8, 2),
                description="transaction amount variação um mes e tres mes anterior",
            ),
        ]
