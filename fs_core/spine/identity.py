from dataclasses import dataclass
from enum import Enum


class IdentityLevel(str, Enum):
    """
    Level at which a DataProduct is keyed.
    """

    BODY = "body"
    FULL = "full"
    GROUP = "group"


class DateLevel(str, Enum):
    """
    Granularity of the business date.
    """

    DATE = "date"
    YEAR_MONTH = "year_month"


@dataclass(frozen=True)
class Identity:
    """
    Describes how a DataProduct identifies an entity.

    This is the contract between a DataProduct and the Feature Store.

    Example (SIBA):

        Identity(
            id_column="ccpf_cnpj_pssoa_incl",
            identity_level=IdentityLevel.BODY,
            date_column="nano_mes",
            date_level=DateLevel.YEAR_MONTH,
        )

    Example (Extrato):

        Identity(
            id_column="ccpf_cnpj_pssoa_coplt",
            identity_level=IdentityLevel.FULL,
            date_column="dt_lcto",
            date_level=DateLevel.DATE,
        )
    """

    id_column: str

    identity_level: IdentityLevel

    date_column: str

    date_level: DateLevel

    person_type_column: str | None = None
