"""Low-cost host capacity checks shared by background and admission work."""

import os


def has_at_most_8_gib() -> bool:
    """Opt in only for known physical memory sizes at or below 8 GiB."""
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
    except (AttributeError, OSError, ValueError):
        return False
    return pages > 0 and page_size > 0 and pages * page_size <= 8 * 1024**3
