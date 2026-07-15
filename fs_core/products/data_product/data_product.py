from abc import ABC, abstractmethod

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import SparkSession
from pyspark.sql import types as t

from fs_core.products.definitions.feature_spec import FeatureSpec
from fs_core.spine.identity import Identity
from fs_core.products.definitions.metric_definition import MetricDefinition
from fs_core.products.definitions.output_schema import OutputFeature
from fs_core.products.utils.feature_generator import FeatureGenerator


class DataProduct(ABC):
    """
    Base class for every DataProduct.

    A DataProduct is responsible for exposing its source data,
    identity definition, metrics and desired features.
    """

    NAME: str
    VERSION: str
    DESCRIPTION: str

    # Metadata

    @property
    @abstractmethod
    def name(self) -> str:
        """Unique product name."""
        return self.NAME

    @property
    def version(self) -> str:
        return self.VERSION

    @property
    def description(self) -> str:
        return self.DESCRIPTION

    # Identity

    @abstractmethod
    def identity(self) -> Identity:
        """
        Returns the identity specification of this DataProduct.
        """
        raise NotImplementedError

    # Source

    @abstractmethod
    def prepare_source_data(self, spark: SparkSession) -> DataFrame:
        """
        Reads and prepares the source dataframe.

        Responsibilities:
            - Read source tables
            - Apply business filters
            - Rename columns
            - Join auxiliary tables if necessary
            - Return one normalized dataframe
        """
        raise NotImplementedError

    # Metrics

    @abstractmethod
    def metrics(self) -> list[MetricDefinition]:
        """
        Returns all business metrics available in this DataProduct.

        Each MetricDefinition contains the information required
        to automatically generate aggregation features.
        """
        raise NotImplementedError

    # Output Schema

    @abstractmethod
    def output_schema(self) -> list[OutputFeature]:
        """
        Final schema after feature generation.
        """
        raise NotImplementedError

    def features(self) -> list[FeatureSpec]:
        """List all generated features."""
        return FeatureGenerator.generate(
            metrics=self.metrics(),
            date_level=self.identity().date_level,
        )
    

    def filter_prepare_date(self):
        # use SpineBuilder.instance(spark) to filter prepare_source_data
        # use filter_preprare_data in featureEngine instead of prepare_source_data and handle spine | no spine cases
