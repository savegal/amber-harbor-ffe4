"""Render captured Telegram panels as labelled phone layout mockups for QA."""
from __future__ import annotations

import argparse
from html.parser import HTMLParser
import json
from pathlib import Path
import re

from PIL import Image, ImageDraw, ImageFont


class Text(HTMLParser):
    def __init__(self):
        super().__init__()
        self.lines, self.current, self.quote, self.bold = [], "", False, 0
        self.line_quote, self.line_bold = False, False

    def flush(self):
        self.lines.append((self.current, self.line_quote, self.line_bold))
        self.current, self.line_quote, self.line_bold = "", self.quote, False

    def handle_starttag(self, tag, attrs):
        if tag == "blockquote":
            self.quote = True
        if tag == "b":
            self.bold += 1

    def handle_endtag(self, tag):
        if tag == "blockquote":
            self.quote = False
        if tag == "b":
            self.bold -= 1

    def handle_data(self, text):
        parts = text.split("\n")
        for index, part in enumerate(parts):
            self.current += part
            self.line_quote |= self.quote
            self.line_bold |= bool(self.bold)
            if index < len(parts) - 1:
                self.flush()


def font(size, bold=False):
    return ImageFont.truetype("C:/Windows/Fonts/seguisb.ttf" if bold else "C:/Windows/Fonts/segoeui.ttf", size)


def label_width(text, face):
    if text and ord(text[0]) >= 0x2000:
        symbol = ImageFont.truetype("C:/Windows/Fonts/seguisym.ttf", face.size)
        return symbol.getlength(text[0]) + face.getlength(text[1:])
    return face.getlength(text)


def draw_label(draw, point, text, face, color):
    x, y = point
    if text and ord(text[0]) >= 0x2000:
        symbol = ImageFont.truetype("C:/Windows/Fonts/seguisym.ttf", face.size)
        draw.text((x, y), text[0], font=symbol, fill=color)
        x += symbol.getlength(text[0])
        text = text[1:]
    draw.text((x, y), text, font=face, fill=color)


def wrap(text, face, width):
    lines, line = [], ""
    for token in re.findall(r"\S+\s*", text):
        if line and face.getlength(line + token) > width:
            lines.append(line.rstrip())
            line = ""
        while face.getlength(token) > width:
            cut = 1
            while cut < len(token) and face.getlength(token[:cut + 1]) <= width:
                cut += 1
            lines.append(token[:cut])
            token = token[cut:]
        line += token
    if line:
        lines.append(line.rstrip())
    return lines or [""]


def render(panel, width, light, path):
    theme = ({"bg": "#dbe5de", "bar": "#ffffff", "bubble": "#ffffff", "button": "#d1e4f1", "text": "#172638", "muted": "#657689"}
             if light else {"bg": "#0e1621", "bar": "#17212b", "bubble": "#182533", "button": "#23394b", "text": "#edf2f7", "muted": "#9aaec1"})
    parser = Text()
    parser.feed(panel["text"])
    parser.flush()
    lines, y = [], 108
    for text, quote, bold in parser.lines:
        face = font(16, bold)
        for line in wrap(text, face, width - 50 - (10 if quote else 0)):
            lines.append((line, y, quote, face))
            y += 23 if line else 12
    bubble_end = y + 10
    height = max(640, bubble_end + len(panel["rows"]) * 46 + 76)
    image = Image.new("RGB", (width, height), theme["bg"])
    draw = ImageDraw.Draw(image)
    draw.rectangle((0, 0, width, 84), fill=theme["bar"])
    draw.text((14, 7), f"МАКЕТ · {width} PX", font=font(11), fill=theme["muted"])
    draw.text((18, 36), "‹", font=font(25), fill=theme["text"])
    draw.text((54, 32), "Static Bot", font=font(18, True), fill=theme["text"])
    draw.text((54, 57), "Предпросмотр оформления", font=font(11), fill=theme["muted"])
    draw.rounded_rectangle((10, 94, width - 10, bubble_end), radius=12, fill=theme["bubble"])
    for line, line_y, quote, face in lines:
        if quote:
            draw.rectangle((21, line_y, 24, line_y + 22), fill="#6ba5cd")
        draw_label(draw, (28 if quote else 22, line_y), line, face, theme["text"])
    clipped = []
    y = bubble_end + 5
    styles = panel.get("styles") or [[None] * len(row) for row in panel["rows"]]
    colors = {"primary": "#2477c9", "success": "#208048", "danger": "#b53d4c"}
    for row, row_styles in zip(panel["rows"], styles, strict=True):
        cell = (width - 20 - 4 * (len(row) - 1)) / len(row)
        for index, label in enumerate(row):
            x = 10 + index * (cell + 4)
            color = colors.get(row_styles[index])
            draw.rounded_rectangle((x, y, x + cell, y + 40), radius=8, fill=color or theme["button"])
            face = font(14)
            original = label
            if label_width(label, face) > cell - 20:
                clipped.append(original)
                while label and label_width(label + "…", face) > cell - 20:
                    label = label[:-1]
                label += "…"
            draw_label(draw, (x + (cell - label_width(label, face)) / 2, y + 10), label, face, "#ffffff" if color else theme["text"])
        y += 46
    draw.rounded_rectangle((10, height - 48, width - 10, height - 8), radius=20, fill=theme["bar"])
    draw.text((27, height - 37), "Сообщение…", font=font(15), fill=theme["muted"])
    image.save(path)
    return {"name": panel["name"], "width": width, "height": height, "clipped": clipped, "file": str(path)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    panels = json.loads(args.input.read_text(encoding="utf-8"))
    report = []
    for index, panel in enumerate(panels):
        for width in (320, 390):
            for light in (False, True):
                path = args.output / f"{index:02d}-{width}-{'light' if light else 'dark'}.png"
                report.append(render(panel, width, light, path))
    (args.output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    selected = [index for index, panel in enumerate(panels) if panel["name"] in {
        "Центр управления", "Авторассылка · настройки", "Авторассылка · подтверждение",
        "Авторассылка · работает", "Пост по условию", "Выбор условия"}]
    sheet = Image.new("RGB", (810, ((len(selected) + 1) // 2) * 970 + 20), "#202731")
    for position, index in enumerate(selected):
        shot = Image.open(args.output / f"{index:02d}-390-dark.png")
        if shot.height > 950:
            shot = shot.resize((int(390 * 950 / shot.height), 950))
        sheet.paste(shot, (10 + position % 2 * 400, 10 + position // 2 * 970))
    sheet.save(args.output / "overview.png")
    warnings = [item for item in report if item["clipped"] and not item["file"].endswith("light.png")]
    print(json.dumps({"panels": len(panels), "warnings": warnings}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
