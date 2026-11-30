"""Social preview metadata and the packaged Labelwatch card."""

import os
from html import escape as _esc
from pathlib import Path
from typing import Optional

SITE_URL = os.environ.get("LABELWATCH_SITE_URL", "https://labelwatch.neutral.zone")
CARD_FILE = Path(__file__).resolve().parent / "_instruments" / "social-card-v1.png"
RECENT_CARD_PATH = "/instruments/" + CARD_FILE.name


def render_social_meta(
    title: str,
    description: str,
    *,
    canonical: Optional[str] = None,
    og_type: str = "website",
    image_path: str = "/" + CARD_FILE.name,
) -> str:
    """Render social preview metadata for a public HTML page."""
    image_url = SITE_URL + image_path
    canonical_tag = (
        f"<link rel=\"canonical\" href=\"{_esc(canonical)}\"/>"
        if canonical else ""
    )
    og_url_tag = (
        f"<meta property=\"og:url\" content=\"{_esc(canonical)}\"/>"
        if canonical else ""
    )
    return (
        f"<meta name=\"description\" content=\"{_esc(description)}\"/>"
        f"<meta property=\"og:title\" content=\"{_esc(title)}\"/>"
        f"<meta property=\"og:description\" content=\"{_esc(description)}\"/>"
        f"<meta property=\"og:type\" content=\"{_esc(og_type)}\"/>"
        f"{og_url_tag}"
        f"<meta property=\"og:site_name\" content=\"Labelwatch\"/>"
        f"<meta property=\"og:image\" content=\"{_esc(image_url)}\"/>"
        f"<meta property=\"og:image:width\" content=\"1200\"/>"
        f"<meta property=\"og:image:height\" content=\"630\"/>"
        f"<meta property=\"og:image:alt\" content=\"Labelwatch — observe moderation-label testimony without treating it as truth.\"/>"
        f"<meta name=\"twitter:card\" content=\"summary_large_image\"/>"
        f"<meta name=\"twitter:title\" content=\"{_esc(title)}\"/>"
        f"<meta name=\"twitter:description\" content=\"{_esc(description)}\"/>"
        f"<meta name=\"twitter:image\" content=\"{_esc(image_url)}\"/>"
        f"{canonical_tag}"
    )
