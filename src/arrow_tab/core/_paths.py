import re

# Characters Windows forbids in file names (plus ASCII control characters).
# "/" and "\" would also create sub-folders, and ":" silently writes to a hidden
# NTFS alternate data stream instead of a normal file.
_FORBIDDEN = re.compile(r'[<>:"/\\|?*\x00-\x1f]')

_WINDOWS_RESERVED = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}


def safe_filename(name: str) -> str:
    """Turn a datasource or pipeline name into something safe to use in a path.

    Only the on-disk name changes: the original name is still what is shown and
    published to Tableau.
    """
    cleaned = _FORBIDDEN.sub("_", name).strip()
    # Windows drops trailing dots and spaces, which can make two names collide.
    cleaned = cleaned.rstrip(". ")
    if not cleaned:
        return "_"
    if cleaned.split(".")[0].upper() in _WINDOWS_RESERVED:
        cleaned = "_" + cleaned
    return cleaned
