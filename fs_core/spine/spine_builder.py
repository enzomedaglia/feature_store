from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from fs_core.spine.identity import (
    Identity,
    IdentityLevel,
    DateLevel,
)


class SpineBuilder:
    """
    Singleton responsible for managing the execution Spine.

    Responsibilities
    ----------------
    - Build the canonical Spine.
    - Store the execution context.
    - Provide the processing population.
    - Resolve joins for DataProducts.
    - Convert the final output identity.

    Every execution of FeatureEngine owns exactly one SpineBuilder.
    """

    _instance = None

    # ------------------------------------------------------------------
    # Singleton
    # ------------------------------------------------------------------

    @classmethod
    def initialize(
        cls,
        spark: SparkSession,
    ) -> "SpineBuilder":

        cls._instance = cls(spark)

        return cls._instance

    @classmethod
    def instance(cls) -> "SpineBuilder":

        if cls._instance is None:
            raise RuntimeError("SpineBuilder.initialize() must be called first.")

        return cls._instance

    # ------------------------------------------------------------------

    def __init__(
        self,
        spark: SparkSession,
    ):

        self.spark = spark

        self._spine_df: DataFrame | None = None

        self._people_to_process: list[str] | None = None

        self._reference_date: str | None = None

    # ------------------------------------------------------------------
    # Build
    # ------------------------------------------------------------------

    def build(
        self,
        spine_df: DataFrame | None = None,
        people_to_process: list[str] | None = None,
        reference_date: str | None = None,
    ) -> DataFrame:

        self._people_to_process = people_to_process
        self._reference_date = reference_date

        if spine_df is not None:

            self._spine_df = self._build_from_dataframe(
                spine_df,
            )

        else:

            self._spine_df = self._build_from_people()

        return self._spine_df

    # ------------------------------------------------------------------

    def population(self) -> DataFrame:

        if self._spine_df is None:
            raise RuntimeError("Spine has not been built.")

        return self._spine_df

    def reference_date(self) -> str | None:
        return self._reference_date

    # ------------------------------------------------------------------
    # Join Resolution
    # ------------------------------------------------------------------

    def id_column(
        self,
        level: IdentityLevel,
    ) -> str:

        return {
            IdentityLevel.BODY: "ccpf_cnpj_pssoa_incl",
            IdentityLevel.FULL: "ccpf_cnpj_pssoa_coplt",
            IdentityLevel.GROUP: "cgrp_econm",
        }[level]

    def date_column(
        self,
        level: DateLevel,
    ) -> str:

        return {
            DateLevel.DATE: "dreft_procs_orige",
            DateLevel.YEAR_MONTH: "nano_mes",
        }[level]

    # ------------------------------------------------------------------
    # Output
    # ------------------------------------------------------------------

    def output(
        self,
        df: DataFrame,
        identity_level: IdentityLevel,
    ) -> DataFrame:

        if identity_level == IdentityLevel.FULL:

            return df

        if identity_level == IdentityLevel.BODY:

            return df.drop("ccpf_cnpj_pssoa_coplt")

        if identity_level == IdentityLevel.GROUP:

            return df.drop(
                "ccpf_cnpj_pssoa_coplt",
                "ccpf_cnpj_pssoa_incl",
            )

        raise ValueError(identity_level)

    # ------------------------------------------------------------------
    # Internal Builders
    # ------------------------------------------------------------------

    def _build_from_dataframe(
        self,
        spine_df: DataFrame,
    ) -> DataFrame:

        return (
            spine_df.transform(self._create_body_id)
            .transform(self._create_person_type)
            .transform(self._create_reference_year_month)
            .transform(self._attach_economic_group)
        )

    def _build_from_people(
        self,
    ) -> DataFrame:

        raise NotImplementedError

    # ------------------------------------------------------------------
    # Transformations
    # ------------------------------------------------------------------

    def _create_body_id(
        self,
        df: DataFrame,
    ) -> DataFrame:

        if "ccpf_cnpj_pssoa_incl" in df.columns:
            return df

        return df.withColumn(
            "ccpf_cnpj_pssoa_incl",
            F.substring(
                "ccpf_cnpj_pssoa_coplt",
                1,
                8,
            ),
        )

    def _create_person_type(
        self,
        df: DataFrame,
    ) -> DataFrame:

        if "ctpo_pssoa" in df.columns:
            return df

        return df.withColumn(
            "ctpo_pssoa",
            F.when(
                F.length("ccpf_cnpj_pssoa_coplt") == 11,
                F.lit("F"),
            ).otherwise(F.lit("J")),
        )

    def _create_reference_year_month(
        self,
        df: DataFrame,
    ) -> DataFrame:

        if "nano_mes" in df.columns:
            return df

        return df.withColumn(
            "nano_mes",
            F.date_format(
                "dreft_procs_orige",
                "yyyyMM",
            ),
        )

    def _attach_economic_group(
        self,
        df: DataFrame,
    ) -> DataFrame:

        #
        # Future implementation:
        #
        # join delta table
        # using ccpf_cnpj_pssoa_coplt
        #
        return df
