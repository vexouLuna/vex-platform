"""Link previews: one page's own title, text and picture in the HTML that preview bots read.

The sites are single-page apps: every path answers the same `index.html`, and the bots that draw previews
(Discord, Bluesky, ...) don't run its JavaScript. A backend that serves the pages worth sharing takes the site's
`index.html`, puts the page's tags in with `with_embed`, and answers that to people and bots alike.
"""

from __future__ import annotations

import html
import re
from dataclasses import dataclass

DESCRIPTION_MAX = 300  # characters; the previews cut it at about this length themselves

_HEAD_END = re.compile(r"</head\s*>", re.IGNORECASE)
# What the shell says about the site as a whole, which the page's own tags replace.
_REPLACED = re.compile(
    r"""<title\b[^>]*>.*?</title\s*>\s*"""
    r"""|<meta\b(?=[^>]*\s(?:name|property)\s*=\s*["']?(?:description["'\s/>]|og:|twitter:))[^>]*>\s*"""
    r"""|<link\b(?=[^>]*\srel\s*=\s*["']?canonical\b)[^>]*>\s*""",
    re.IGNORECASE | re.DOTALL,
)


@dataclass(frozen=True, slots=True)
class EmbedImage:
    """A picture at an absolute https URL. JPEG or PNG: not every preview draws WebP."""

    url: str
    width: int
    height: int
    alt: str = ""


@dataclass(frozen=True, slots=True)
class Embed:
    title: str
    description: str
    url: str  # the page's own absolute URL
    site_name: str
    image: EmbedImage | None = None

    def tags(self) -> str:
        """The `<title>`, `<meta>` and `<link>` tags, every value escaped."""
        text = " ".join(self.description.split())
        if len(text) > DESCRIPTION_MAX:
            text = text[: DESCRIPTION_MAX - 1].rstrip() + "…"
        pairs = [
            ("name", "description", text),
            ("property", "og:type", "website"),
            ("property", "og:site_name", self.site_name),
            ("property", "og:title", self.title),
            ("property", "og:description", text),
            ("property", "og:url", self.url),
            ("name", "twitter:card", "summary_large_image" if self.image else "summary"),
        ]
        if self.image:
            pairs += [
                ("property", "og:image", self.image.url),
                ("property", "og:image:width", str(self.image.width)),
                ("property", "og:image:height", str(self.image.height)),
                ("property", "og:image:alt", self.image.alt),
            ]
        lines = [f"<title>{html.escape(self.title)}</title>"]
        lines += [f'<meta {kind}="{name}" content="{html.escape(value)}">' for kind, name, value in pairs if value]
        lines.append(f'<link rel="canonical" href="{html.escape(self.url)}">')
        return "\n    ".join(lines)


def with_embed(shell: str, embed: Embed) -> str:
    """`shell`, a site's `index.html`, with `embed`'s tags in place of its own title, description and preview tags."""
    end = _HEAD_END.search(shell)
    if end is None:
        raise ValueError("the shell has no </head>")
    head = _REPLACED.sub("", shell[: end.start()])
    return f"{head.rstrip()}\n    {embed.tags()}\n  {shell[end.start() :]}"


__all__ = ["DESCRIPTION_MAX", "Embed", "EmbedImage", "with_embed"]
