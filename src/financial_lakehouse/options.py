"""Job-parameter parsing that works in AWS Glue and locally.

AWS Glue passes job parameters as ``--name value`` pairs in ``sys.argv``.
``awsglue.utils.getResolvedOptions`` only supports required parameters, so this
module adds optional ones with defaults, and does not need the awsglue library.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence


class MissingJobParameterError(ValueError):
    """A required job parameter was not supplied."""


def parse_arguments(argv: Sequence[str]) -> dict[str, str]:
    """Parse ``--name value`` and ``--name=value`` tokens. A flag without a value maps to ``"true"``."""
    parsed: dict[str, str] = {}
    tokens = list(argv)
    index = 0
    while index < len(tokens):
        token = tokens[index]
        if token.startswith("--") and len(token) > 2:
            name, separator, value = token[2:].partition("=")
            if separator:
                parsed[name] = value
            elif index + 1 < len(tokens) and not tokens[index + 1].startswith("--"):
                parsed[name] = tokens[index + 1]
                index += 1
            else:
                parsed[name] = "true"
        index += 1
    return parsed


def resolve_options(
    argv: Sequence[str],
    required: Iterable[str],
    optional: Mapping[str, str | None] | None = None,
) -> dict[str, str | None]:
    """Return the required parameters plus optional ones (using their defaults when absent)."""
    parsed = parse_arguments(argv)
    missing = [name for name in required if not parsed.get(name)]
    if missing:
        raise MissingJobParameterError("Missing job parameter(s): " + ", ".join(f"--{name}" for name in missing))
    resolved: dict[str, str | None] = {name: parsed[name] for name in required}
    for name, default in (optional or {}).items():
        resolved[name] = parsed.get(name, default)
    return resolved


def optional_int(value: str | None) -> int | None:
    """Convert an optional numeric job parameter; empty or missing means ``None``."""
    if value is None or value.strip() == "":
        return None
    return int(value)
