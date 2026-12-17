"""Value parsers for CLI options. Typer handles the rest of the command line."""

_SUFFIXES = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3}


def memory_amount(text: str) -> int:
    """'256Mi' -> 268435456 (bytes). A bare number is treated as bytes.

    Raises ValueError, which Typer turns into a clean "Invalid value" message.
    """
    text = text.strip()
    try:
        for suffix, factor in _SUFFIXES.items():
            if text.endswith(suffix):
                value = int(float(text[: -len(suffix)]) * factor)
                break
        else:
            value = int(text)
    except ValueError:
        raise ValueError(f"invalid memory size: {text!r} (try 256Mi or 1Gi)") from None
    if value < 0:
        raise ValueError(f"must be >= 0, got {text}")
    return value