from dlt.common.exceptions import MissingDependencyException

try:
    from pointblank import Validate
except ModuleNotFoundError:
    raise MissingDependencyException(
        "dlt data quality", ["dlt[data-quality]"], "Validation steps run with `pointblank`."
    )

__all__ = ["Validate"]
