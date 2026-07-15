from pyspark.sql import Column
from pyspark.sql import functions as F


def sum(metric: str) -> Column:
    return F.sum(metric)


def avg(metric: str) -> Column:
    return F.avg(metric)


def min(metric: str) -> Column:
    return F.min(metric)


def max(metric: str) -> Column:
    return F.max(metric)


def count(metric: str) -> Column:
    return F.count(metric)


def count_distinct(metric: str) -> Column:
    return F.count_distinct(metric)


def stddev(metric: str) -> Column:
    return F.stddev(metric)


def median(metric: str) -> Column:
    return F.percentile_approx(metric, 0.5)


def first(metric: str) -> Column:
    return F.first(metric)


def last(metric: str) -> Column:
    return F.last(metric)


_AGGREGATIONS = {
    "sum": sum,
    "avg": avg,
    "min": min,
    "max": max,
    "count": count,
    "count_distinct": count_distinct,
    "stddev": stddev,
    "median": median,
    "first": first,
    "last": last,
}


def get_aggregation(name: str):
    try:
        return _AGGREGATIONS[name]
    except KeyError:
        raise ValueError(f"Unsupported aggregation '{name}'.")
