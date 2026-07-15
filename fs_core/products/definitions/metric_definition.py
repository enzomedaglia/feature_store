from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from pyspark.sql import types as T


class AggregationType(str, Enum):
    SUM = "sum"
    AVG = "avg"
    MIN = "min"
    MAX = "max"
    COUNT = "count"
    COUNT_DISTINCT = "count_distinct"
    MEDIAN = "median"
    STDDEV = "stddev"


@dataclass(frozen=True)
class MetricDefinition:
    """
    Defines a raw business metric and how features should be generated from it.
    """

    name: str

    source_column: str

    # dtype: T.DataType

    # description: str | None = None

    # Optional filter applied before aggregations
    filter_expression: str | None = None

    aggregations: list[AggregationType] = field(default_factory=list)

    windows: list[int] = field(default_factory=list)

    variation_pairs: list[tuple[int, int]] = field(default_factory=list)

    generate_base_feature: bool = False

    def __post_init__(self):

        object.__setattr__(
            self,
            "aggregations",
            self._unique(self.aggregations),
        )

        object.__setattr__(
            self,
            "windows",
            self._unique(self.windows),
        )

        object.__setattr__(
            self,
            "variation_pairs",
            self._unique(self.variation_pairs),
        )

        # object.__setattr__(
        #     self,
        #     "dtype",
        #     self._dtype_valid(self.dtype),
        # )

        # object.__setattr__(
        #     self,
        #     "description",
        #     self._trim_description(self.description),
        # )

    @staticmethod
    def _unique(values):
        """
        Removes duplicates while preserving order.
        """
        return list(dict.fromkeys(values))

    @staticmethod
    def _trim_description(description):
        return description.strip() if description else None

    @staticmethod
    def _dtype_valid(dtype):
        return isinstance(dtype, T.DataType)
