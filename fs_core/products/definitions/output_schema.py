from dataclasses import dataclass
from pyspark.sql import types as T


@dataclass(frozen=True)
class OutputFeature:

    name: str

    dtype: T.DataType

    nullable: bool = True

    description: str | None = None
