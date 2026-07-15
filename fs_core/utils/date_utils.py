from pyspark.sql import Column
from pyspark.sql import functions as F


def to_date(column: str, fmt: str = "yyyy-MM-dd") -> Column:
    """
    Converts a string column to a Spark DateType.
    """
    return F.to_date(F.col(column), fmt)


def year_month_to_date(column: str) -> Column:
    """
    Converts YYYYMM to the first day of the month.
    Example:
        202401 -> 2024-01-01
    """
    return F.to_date(
        F.concat(F.col(column), F.lit("01")),
        "yyyyMMdd",
    )


def date_to_year_month(column: str) -> Column:
    """
    Converts a DateType column to YYYYMM.
    """
    return F.date_format(F.col(column), "yyyyMM")


def truncate_to_month(column: str) -> Column:
    """
    Returns the first day of the month.
    """
    return F.trunc(F.col(column), "month")


def add_days(column: str, days: int) -> Column:
    return F.date_add(F.col(column), days)


def subtract_days(column: str, days: int) -> Column:
    return F.date_sub(F.col(column), days)


def add_months(column: str, months: int) -> Column:
    return F.add_months(F.col(column), months)


def subtract_months(column: str, months: int) -> Column:
    return F.add_months(F.col(column), -months)
