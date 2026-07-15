from pyspark.sql import Column
from pyspark.sql import functions as F

from fs_core.spine.identity import DateLevel


class WindowEngine:
    """
    Creates Spark predicates for filtering records within a time window.
    """

    @staticmethod
    def build(
        *,
        business_date: str,
        reference_date: str,
        date_level: DateLevel,
        window: int,
    ) -> Column:

        if date_level == DateLevel.DATE:
            return WindowEngine._date_window(
                business_date,
                reference_date,
                window,
            )

        if date_level == DateLevel.YEAR_MONTH:
            return WindowEngine._year_month_window(
                business_date,
                reference_date,
                window,
            )

        raise ValueError(f"Unsupported date level: {date_level}")

    @staticmethod
    def _date_window(
        business_date: str,
        reference_date: str,
        days: int,
    ) -> Column:
        """
        Example:
            business_date between reference_date - 90 days
            and reference_date
        """

        return (F.col(business_date) <= F.col(reference_date)) & (
            F.col(business_date) >= F.date_sub(F.col(reference_date), days)
        )

    @staticmethod
    def _year_month_window(
        business_year_month: str,
        reference_year_month: str,
        months: int,
    ) -> Column:
        """
        Example:
            business_year_month between
            add_months(reference_year_month, -12)
            and reference_year_month
        """

        business = F.to_date(
            F.concat(F.col(business_year_month), F.lit("01")),
            "yyyyMMdd",
        )

        reference = F.to_date(
            F.concat(F.col(reference_year_month), F.lit("01")),
            "yyyyMMdd",
        )

        return (business <= reference) & (business >= F.add_months(reference, -months))


# if __name__ == "__main__":
#     condition = WindowEngine.build(
#         business_date=identity.date_column,
#         reference_date=spine_date_column,
#         date_level=identity.date_level,
#         window=feature.window,
#     )

#     df = df.filter(condition)
