from __future__ import annotations

from html.parser import HTMLParser

import pytest

from vex_platform.embeds import DESCRIPTION_MAX, Embed, EmbedImage, with_embed

# The shape of the sites' index.html after a Vite build.
SHELL = """<!DOCTYPE html>
<html lang="en">
  <head>
    <meta charset="UTF-8">
    <link rel="icon" href="/favicon.ico">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>cats</title>
    <meta name="description" content="the site">
    <meta property="og:title" content="the site">
    <meta content="the site" property='og:description' />
    <meta name="twitter:card" content="summary">
    <link rel="canonical" href="https://cats.test/">
    <meta name="theme-color" content="#000000">
    <script type="module" crossorigin src="/assets/index-abc.js"></script>
  </head>
  <body>
    <div id="app"></div>
  </body>
</html>
"""
IMAGE = EmbedImage("https://cats.test/photos/a.jpg", 1600, 1200, "A cat")


class Tags(HTMLParser):
    def __init__(self, page: str) -> None:
        super().__init__()
        self.metas: list[tuple[str, str]] = []
        self.seen: list[str] = []
        self.title = ""
        self.feed(page)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.seen.append(tag)
        found = {k: v or "" for k, v in attrs}
        if tag == "meta" and (name := found.get("name") or found.get("property")):
            self.metas.append((name, found["content"]))

    def handle_data(self, data: str) -> None:
        if self.seen and self.seen[-1] == "title" and not self.title:
            self.title = data


def embed(**kw: object) -> Embed:
    base = {
        "title": "Mochi",
        "description": "♥ 12",
        "url": "https://cats.test/p/1",
        "site_name": "cats",
        "image": IMAGE,
    }
    return Embed(**{**base, **kw})  # type: ignore[arg-type]


def test_the_pages_tags_replace_the_sites():
    page = with_embed(SHELL, embed())
    tags = Tags(page)
    metas = dict(tags.metas)
    assert len(metas) == len(tags.metas)  # nothing twice
    assert tags.title == "Mochi"
    assert (metas["og:title"], metas["og:description"], metas["description"]) == ("Mochi", "♥ 12", "♥ 12")
    assert (metas["og:image"], metas["og:image:width"]) == (IMAGE.url, "1600")
    assert metas["twitter:card"] == "summary_large_image"
    assert metas["theme-color"] == "#000000"
    assert "viewport" in metas
    assert "the site" not in page
    assert page.count("canonical") == 1
    assert '<script type="module" crossorigin src="/assets/index-abc.js"></script>' in page
    assert '<div id="app"></div>' in page


def test_values_cannot_break_out_of_their_tags():
    nasty = "\"><script>alert(1)</script></title></head> \\1 & 'x"
    page = with_embed(SHELL, embed(title=nasty, description=nasty, image=EmbedImage(IMAGE.url, 1, 1, nasty)))
    tags = Tags(page)
    assert tags.seen.count("script") == 1
    metas = dict(tags.metas)
    assert metas["og:title"] == metas["og:description"] == metas["og:image:alt"] == nasty


def test_description_is_one_line_and_cut():
    metas = dict(Tags(with_embed(SHELL, embed(description="a\n\n b " + "x" * 400))).metas)
    assert metas["og:description"].startswith("a b x")
    assert len(metas["og:description"]) == DESCRIPTION_MAX


def test_without_an_image():
    metas = dict(Tags(with_embed(SHELL, embed(image=None))).metas)
    assert metas["twitter:card"] == "summary"
    assert "og:image" not in metas


def test_a_shell_without_a_head_is_refused():
    with pytest.raises(ValueError, match="</head>"):
        with_embed("<p>502</p>", embed())
