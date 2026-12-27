"""
The tools we draw the diagrams of the tutorial with.

A diagram is a function that receives a Canvas and puts boxes, arrows, icons and text on it. We
call each function twice, with the light colors and with the dark ones, so both versions always say
the same.

The text of the diagrams is stored as shapes. When a browser shows an SVG as an image, it doesn't
load the fonts the image asks for. With shapes, the diagram looks the same everywhere, and that
includes the README on GitHub.
"""
import html
import re
from functools import cache
from pathlib import Path

import uharfbuzz
from fontTools.pens.svgPathPen import SVGPathPen

HERE = Path(__file__).parent
FONTS = {"sans": HERE / "fonts" / "WorkSans.ttf", "code": HERE / "fonts" / "JetBrainsMono.ttf"}
UNITS = 1000  # both fonts draw their letters on a square of 1000 units

# Each color has a role, with a value for light mode and one for dark mode
COLORS = {
    # Text
    "ink": ("#1E2A38", "#E6EBF0"),
    "soft": ("#52687A", "#A9B8C6"),
    "on panel": ("#FFFFFF", "#FFFFFF"),
    "on color": ("#172243", "#111A24"),
    # Lines
    "arrow": ("#647D90", "#8CA3B5"),
    "on panel arrow": ("#FFFFFF", "#FFFFFF"),
    # Boxes
    "panel": ("#1E2A38", "#263646"),
    "card": ("#EEF1F4", "#22303E"),
    "node": ("#DDE3E9", "#2F4153"),
    "white": ("#FFFFFF", "#1B2733"),
    "code": ("#DCEFF7", "#1C3A49"),
    "slate": ("#647D90", "#5A7387"),
    "track": ("#DDE3E9", "#2F4153"),
    # The colors with a meaning: ingestion, transformation and serving
    "coral": ("#FF6F61", "#FF7F72"),
    "blue": ("#00A8CC", "#1DB4D6"),
    "lime": ("#A8D44C", "#A8D44C"),
    # A big blue area, like the frame of a block. In dark mode, the normal blue would be too bright
    "stage": ("#00A8CC", "#125468"),
    "on stage": ("#172243", "#E6EBF0"),
    "coral soft": ("#FFE1DD", "#4A2D2E"),
    "blue soft": ("#D3EFF6", "#1A3F4C"),
    "lime soft": ("#EAF5D3", "#34431F"),
    # Accents
    "royal": ("#4169E1", "#7C97F2"),
    "lavender": ("#B39DDB", "#B39DDB"),
    "cream": ("#F9EED2", "#3B3526"),
    "yellow": ("#FFD966", "#E9C04B"),
    "green": ("#2E9E5B", "#5CCB8A"),
    "red": ("#E03131", "#FF6B6B"),
    # A terminal is dark in both modes
    "screen": ("#1E2A38", "#0E161E"),
    "screen edge": ("#1E2A38", "#34465A"),
    "screen text": ("#DCE3EA", "#DCE3EA"),
    "screen soft": ("#93A5B5", "#93A5B5"),
    "screen cyan": ("#56C8E3", "#56C8E3"),
    "screen green": ("#6FD49A", "#6FD49A"),
    "screen bar": ("#FF7F72", "#FF7F72"),
    "screen track": ("#3A4B5C", "#2A3947"),
}


@cache
def font(family, weight):
    result = uharfbuzz.Font(uharfbuzz.Face(uharfbuzz.Blob.from_file_path(FONTS[family])))
    result.set_variations({"wght": weight})
    return result


@cache
def shape(text, family, weight):
    """
    Finds the letters of a text and where each of them goes. HarfBuzz, the library that does it in
    most browsers too, takes care of the space between pairs like "To" or "AV".
    """
    buffer = uharfbuzz.Buffer()
    buffer.add_str(text)
    buffer.guess_segment_properties()
    uharfbuzz.shape(font(family, weight), buffer, {"liga": family == "sans", "calt": False})
    letters, position = [], 0
    for info, place in zip(buffer.glyph_infos, buffer.glyph_positions):
        letters.append((info.codepoint, position + place.x_offset))
        position += place.x_advance
    return letters, position


@cache
def outline(letter, family, weight):
    pen = SVGPathPen(None, ntos=lambda number: str(round(number)))
    font(family, weight).draw_glyph_with_pen(letter, pen)
    return pen.getCommands()


@cache
def artwork(folder, name):
    """
    Returns the drawing inside an SVG file, without the <svg> tag around it.
    """
    text = (HERE / folder / f"{name}.svg").read_text()
    inside = re.search(r"<svg[^>]*>(.*)</svg>", text, re.S).group(1)
    inside = re.sub(r"<title>.*?</title>|<path stroke=\"none\"[^>]*/>", "", inside, flags=re.S)
    return re.sub(r"\s+", " ", inside).strip()


class Canvas:
    def __init__(self, width, height, title, description, dark=False):
        self.width, self.height = width, height
        self.title, self.description = title, description
        self.dark = dark
        self.shapes = []
        self.letters = {}

    def color(self, name):
        return COLORS[name][self.dark] if name in COLORS else name

    def add(self, shape):
        self.shapes.append(shape)

    def box(self, x, y, width, height, fill="card", radius=10, stroke=None, dash=None, line=2):
        extra = ""
        if stroke:
            extra = f' stroke="{self.color(stroke)}" stroke-width="{line}"'
            if dash:
                extra += f' stroke-dasharray="{dash}"'
        fill = "none" if fill is None else self.color(fill)
        self.add(
            f'<rect x="{x:g}" y="{y:g}" width="{width:g}" height="{height:g}" rx="{radius}" '
            f'fill="{fill}"{extra}/>'
        )

    def circle(self, x, y, radius, fill):
        self.add(f'<circle cx="{x:g}" cy="{y:g}" r="{radius:g}" fill="{self.color(fill)}"/>')

    def text(self, x, y, text, size=17, weight=500, color="ink", align="middle", family="sans"):
        """
        Writes one line of text. y is the line the letters stand on.
        """
        letters, width = shape(text, family, weight)
        scale = size / UNITS
        x -= {"start": 0, "middle": width / 2, "end": width}[align] * scale
        uses = []
        for letter, position in letters:
            path = outline(letter, family, weight)
            if path:
                name = f"{family[0]}{weight}-{letter}"
                self.letters[name] = path
                uses.append(f'<use href="#{name}" x="{position}"/>')
        self.add(
            f'<g fill="{self.color(color)}" transform="translate({x:.1f} {y:.1f}) '
            f'scale({scale:.4f} {-scale:.4f})">{"".join(uses)}</g>'
        )

    def lines(self, x, y, lines, size=17, space=1.35, **options):
        """
        Writes several lines of text, centered around y.
        """
        first = y - (len(lines) - 1) * size * space / 2 + size * 0.35
        for number, line in enumerate(lines):
            self.text(x, first + number * size * space, line, size=size, **options)

    def icon(self, name, x, y, size=40, color="ink", line=1.6):
        """
        Draws an icon of Tabler with its center in x, y.
        """
        self.add(
            f'<g transform="translate({x - size / 2:g} {y - size / 2:g}) scale({size / 24:.4f})" '
            f'fill="none" stroke="{self.color(color)}" stroke-width="{line}" '
            f'stroke-linecap="round" stroke-linejoin="round">{artwork("icons", name)}</g>'
        )

    def logo(self, name, x, y, size=40, color="ink"):
        """
        Draws a logo of Simple Icons with its center in x, y.
        """
        self.add(
            f'<g transform="translate({x - size / 2:g} {y - size / 2:g}) scale({size / 24:.4f})" '
            f'fill="{self.color(color)}">{artwork("logos", name)}</g>'
        )

    def mageml(self, x, y, height=36):
        """
        Draws the logo of MageML with its center in x, y.
        """
        scale = height / 14
        first, last = "#9A7BF5", "#4CC0FF"
        self.add(
            f'<linearGradient id="mageml" x1="0" x2="1"><stop offset=".28" stop-color="{first}"/>'
            f'<stop offset="1" stop-color="{last}"/></linearGradient>'
            f'<g transform="translate({x - 10 * scale:g} {y - 7 * scale:g}) scale({scale:.4f})" '
            f'fill="url(#mageml)">{artwork("logos", "mageml")}</g>'
        )

    def arrow(self, *points, color="arrow", line=3, head=True, dash=None, corner=12):
        """
        Draws a line through the points, with round corners and an arrow head at the end.
        """
        # When an arrow is straight, two of its points can be the same. We keep one.
        points = [point for point, before in zip(points, [None, *points]) if point != before]
        path = f"M{points[0][0]:g} {points[0][1]:g}"
        for before, here, after in zip(points, points[1:], points[2:]):
            start = self._towards(here, before, corner)
            end = self._towards(here, after, corner)
            path += f"L{start[0]:g} {start[1]:g}Q{here[0]:g} {here[1]:g} {end[0]:g} {end[1]:g}"
        x, y = points[-1]
        path += f"L{x:g} {y:g}"
        style = (
            f'fill="none" stroke="{self.color(color)}" stroke-width="{line}" '
            f'stroke-linecap="round" stroke-linejoin="round"'
        )
        extra = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(f'<path d="{path}" {style}{extra}/>')
        if head:
            # Two short lines that start at the tip and open 45 degrees to each side
            before = self._towards(points[-1], points[-2], 1)
            dx, dy = x - before[0], y - before[1]
            size = 2.6 * line
            wings = [(x - size * (dx + side * dy), y - size * (dy - side * dx)) for side in (1, -1)]
            (x1, y1), (x2, y2) = wings
            self.add(f'<path d="M{x1:g} {y1:g}L{x:g} {y:g}L{x2:g} {y2:g}" {style}/>')

    @staticmethod
    def _towards(start, end, distance):
        """
        The point at a distance from start, on the way to end.
        """
        dx, dy = end[0] - start[0], end[1] - start[1]
        length = (dx**2 + dy**2) ** 0.5
        step = min(distance, length / 2) / length
        return start[0] + dx * step, start[1] + dy * step

    def check(self, x, y, size=30):
        """
        The mark we put on the parts that are ready.
        """
        self.circle(x, y, size / 2, "green")
        self.icon("check", x, y, size * 0.72, "white", line=3)

    def save(self, path):
        letters = "".join(f'<path id="{name}" d="{d}"/>' for name, d in self.letters.items())
        path.write_text(
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {self.width} {self.height}" '
            f'width="{self.width}" height="{self.height}" role="img">'
            f"<title>{html.escape(self.title)}</title>"
            f"<desc>{html.escape(self.description)}</desc>"
            f"<defs>{letters}</defs>{''.join(self.shapes)}</svg>\n"
        )
