from fs_core.spine.identity import DateLevel
from fs_core.products.definitions.metric_definition import AggregationType


class FeatureNameBuilder:
    """
    Builds feature names following the bank naming convention.
    """

    MAX_NAME_LENGTH = 50

    _AGGREGATION_LABELS = {
        AggregationType.SUM: "tot",
        AggregationType.MIN: "min",
        AggregationType.MAX: "max",
        AggregationType.AVG: "med",
        AggregationType.MEDIAN: "mdana",
        AggregationType.STDDEV: "dsvio_padrao",
        AggregationType.COUNT: "qtd",
        AggregationType.COUNT_DISTINCT: "qtd_dist",
    }

    _MONTH_LABELS = {
        1: "um_mes",
        2: "dois_mes",
        3: "tres_mes",
        6: "seis_mes",
        12: "doze_mes",
    }

    _DAY_LABELS = {
        1: "um_dia",
        7: "sete_dia",
        15: "quinze_dia",
        30: "um_mes",
        60: "dois_mes",
        90: "tres_mes",
        180: "seis_mes",
        365: "doze_mes",
    }

    @classmethod
    def build_base(
        cls,
        metric_name: str,
    ) -> str:
        """
        Example:
            plim_utilzd_base
        """
        return cls._validate(f"{metric_name}_base")

    @classmethod
    def build(
        cls,
        metric_name: str,
        aggregation: AggregationType,
        window: int,
        date_level: DateLevel,
    ) -> str:
        """
        Example:
            plim_utilzd_tot_tres_per_anter
        """

        aggregation_label = cls._AGGREGATION_LABELS[aggregation]

        window_label = cls.window_label(
            window,
            date_level,
        )

        return cls._validate(
            f"{metric_name}_{aggregation_label}_{window_label}_per_anter"
        )

    @classmethod
    def build_variation(
        cls,
        metric_name: str,
        first_window: int,
        second_window: int,
        date_level: DateLevel,
    ) -> str:
        """
        Example:
            plim_utilzd_um_mes_tres_mes
        """

        first = cls.window_label(
            first_window,
            date_level,
        )

        second = cls.window_label(
            second_window,
            date_level,
        )

        return cls._validate(f"{metric_name}_{first}_{second}")

    @classmethod
    def window_label(
        cls,
        window: int,
        date_level: DateLevel,
    ) -> str:

        if date_level == DateLevel.YEAR_MONTH:
            try:
                return cls._MONTH_LABELS[window]
            except KeyError:
                raise ValueError(f"Unsupported monthly window: {window}")

        try:
            return cls._DAY_LABELS[window]
        except KeyError:
            raise ValueError(f"Unsupported daily window: {window}")

    @classmethod
    def _validate(
        cls,
        feature_name: str,
    ) -> str:

        if len(feature_name) > cls.MAX_NAME_LENGTH:
            raise ValueError(
                f"Feature name exceeds {cls.MAX_NAME_LENGTH} characters: "
                f"{feature_name}"
            )

        return feature_name

    @classmethod
    def validate_windows(
        cls,
        windows: list[int],
        date_level: DateLevel,
    ) -> None:
        """
        Validates that all configured windows are supported for the given
        temporal granularity.
        """

        supported = (
            cls._MONTH_LABELS if date_level == DateLevel.YEAR_MONTH else cls._DAY_LABELS
        )

        unsupported = [window for window in windows if window not in supported]

        if unsupported:
            granularity = "monthly" if date_level == DateLevel.YEAR_MONTH else "daily"

            raise ValueError(
                f"Unsupported {granularity} window(s): "
                f"{unsupported}. "
                f"Supported values are: {list(supported.keys())}"
            )
