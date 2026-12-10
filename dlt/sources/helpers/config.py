import os
from typing import Any, Tuple

import dlt


def set_dlt_config(config: dict[str, Any], *, sections: Tuple[str, ...] = ()) -> None:
    """
    Set DLT secrets recursively from a configuration dictionary.
    Supports environment variable resolution for values prefixed with 'env:'.

    Keys may contain dots: they are passed to the provider as a single key instead of being
    split into sections like `dlt.secrets["a.b"]` does.

    Args:
        config (dict[str, Any]): Dictionary with configuration values
        sections (Tuple[str, ...]): Sections of the nested keys (internal use)
    """
    for key, value in config.items():
        if isinstance(value, dict):
            set_dlt_config(value, sections=(*sections, key))
            continue

        if isinstance(value, str) and value.startswith("env:"):
            value = os.getenv(value[4:])  # Strip 'env:' prefix

        dlt.secrets.writable_provider.set_value(key, value, None, *sections)
