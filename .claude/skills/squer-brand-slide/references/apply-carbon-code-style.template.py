#!/usr/bin/env python3
"""Apply carbon.now.sh-style code formatting to a SQUER-branded PPTX deck.

This is a template. Before running:

  1. Install deps:  pip install python-pptx Pygments lxml
  2. Edit the CONFIGURATION block below (INPUT, OUTPUT, TARGET_SLIDES).
  3. Adjust DARK_FILLS / palette / font if the deck uses a variant.
  4. Run:  python apply-carbon-code-style.py

What it does: on the slides listed in TARGET_SLIDES, finds every code
text-frame (heuristic: >=3 paragraphs, every <a:r> uses Consolas),
tokenises the content with Pygments (C# or JSON), and rebuilds the
frame with per-run colours from the VS Code Dark+ palette. Restyles
the backing card to #1E1E1E, injects three macOS-style traffic-light
dots at the card's top-left (skipped when the card is shared with a
language label / section title above the code), and shifts the code
text down so the first line clears the chrome.

Card corners stay square — rounded corners clash with SQUER's adjacent
rectangular label bars. See `code-block-recipe.md` §5 for rationale.

Every other slide is left untouched.
"""
from __future__ import annotations

from pathlib import Path

from lxml import etree
from pptx import Presentation
from pygments import lex
from pygments.lexers.data import JsonLexer
from pygments.lexers.dotnet import CSharpLexer
from pygments.token import Comment, Keyword, Name, Number, String

# --- CONFIGURATION — edit these three lines for your deck ------------------
INPUT = Path("path/to/your-deck.pptx")
OUTPUT = Path("path/to/your-deck-carbon.pptx")
TARGET_SLIDES: list[int] = []      # 1-based slide indices, e.g. [4, 12, 20]

# --- palette & geometry — override if the deck uses a brand variant --------
BG = "1E1E1E"
DOT_COLOURS = ["FF5F56", "FFBD2E", "27C93F"]
DARK_FILLS = {"1C2530", "2B3646", "354358"}  # SQUER dark-card fills
CODE_FONT = "JetBrains Mono"
TOP_SHIFT_EMU = 220_000            # ~0.24 inch — shift code down to clear chrome
DOT_DIAMETER_EMU = 100_000         # ~0.10 inch
DOT_LEFT_OFFSETS = [80_000, 230_000, 380_000]
DOT_TOP_OFFSET = 55_000
SLIDE_BOTTOM_LIMIT = 6_450_000     # keep cards from sliding over the footer

NS = {
    "a": "http://schemas.openxmlformats.org/drawingml/2006/main",
    "p": "http://schemas.openxmlformats.org/presentationml/2006/main",
}


def qn(tag: str) -> str:
    prefix, local = tag.split(":")
    return "{%s}%s" % (NS[prefix], local)


# --- Pygments token → colour (VS Code Dark+) --------------------------------
def colour_for(tok) -> tuple[str, bool]:
    """Return (hex, italic) for a Pygments token type."""
    if tok in Comment:
        return "6A9955", True
    if tok in Keyword:
        return "569CD6", False
    if tok in String:
        return "CE9178", False
    if tok in Number:
        return "B5CEA8", False
    if tok in Name.Class or tok in Name.Namespace or tok in Name.Builtin:
        return "4EC9B0", False
    if tok in Name.Function:
        return "DCDCAA", False
    if tok in Name.Tag or tok in Name.Attribute:
        return "9CDCFE", False
    return "D4D4D4", False


def pick_lexer(text: str):
    stripped = text.lstrip()
    has_csharp = any(k in text for k in ("var ", "await ", "using var", "public ", "private "))
    if stripped.startswith(("{", "[", '"')) and not has_csharp:
        return JsonLexer()
    return CSharpLexer()


def tokenize_lines(text: str, lexer):
    """Yield one list of (colour, italic, chunk) per source line."""
    line: list[tuple[str, bool, str]] = []
    for tok, val in lex(text, lexer):
        if not val:
            continue
        colour, italic = colour_for(tok)
        parts = val.split("\n")
        for i, part in enumerate(parts):
            if part:
                line.append((colour, italic, part))
            if i < len(parts) - 1:
                yield line
                line = []
    yield line


# --- XML inspection helpers -------------------------------------------------
def is_code_shape(sp) -> bool:
    """A code shape = every <a:r> uses Consolas AND the frame has >=3 paragraphs."""
    paras = sp.findall("p:txBody/a:p", NS)
    if len(paras) < 3:
        return False
    runs = sp.findall(".//a:r", NS)
    if not runs:
        return False
    for r in runs:
        latin = r.find("a:rPr/a:latin", NS)
        if latin is None or latin.get("typeface") != "Consolas":
            return False
    return True


def shape_bbox(sp):
    off = sp.find(".//a:xfrm/a:off", NS)
    ext = sp.find(".//a:xfrm/a:ext", NS)
    if off is None or ext is None:
        return None
    return int(off.get("x")), int(off.get("y")), int(ext.get("cx")), int(ext.get("cy"))


def solid_fill_rgb(sp) -> str | None:
    c = sp.find("p:spPr/a:solidFill/a:srgbClr", NS)
    return c.get("val") if c is not None else None


def find_backing_card(sp_tree, text_bbox):
    """Smallest dark-filled rect whose bounding box contains the code shape."""
    tx, ty, tcx, tcy = text_bbox
    candidates = []
    for sp in sp_tree.findall("p:sp", NS):
        rgb = solid_fill_rgb(sp)
        if rgb not in DARK_FILLS:
            continue
        bb = shape_bbox(sp)
        if bb is None:
            continue
        x, y, cx, cy = bb
        if x <= tx + 1 and y <= ty + 1 and x + cx >= tx + tcx - 1 and y + cy >= ty + tcy - 1:
            candidates.append((cx * cy, sp))
    if not candidates:
        return None
    candidates.sort(key=lambda t: t[0])
    return candidates[0][1]


def max_cnvpr_id(sp_tree) -> int:
    ids = [
        int(e.get("id"))
        for e in sp_tree.findall(".//p:cNvPr", NS)
        if e.get("id") and e.get("id").isdigit()
    ]
    return max(ids) if ids else 1


# --- XML mutators -----------------------------------------------------------
def restyle_card(card) -> None:
    for xp in ("p:spPr/a:solidFill/a:srgbClr", "p:spPr/a:ln/a:solidFill/a:srgbClr"):
        c = card.find(xp, NS)
        if c is not None:
            c.set("val", BG)


def make_dot(next_id: int, card_off, left_offset: int, colour: str):
    x = card_off[0] + left_offset
    y = card_off[1] + DOT_TOP_OFFSET
    sp = etree.Element(qn("p:sp"))
    nvSpPr = etree.SubElement(sp, qn("p:nvSpPr"))
    cNvPr = etree.SubElement(nvSpPr, qn("p:cNvPr"))
    cNvPr.set("id", str(next_id))
    cNvPr.set("name", f"CarbonDot{next_id}")
    etree.SubElement(nvSpPr, qn("p:cNvSpPr"))
    etree.SubElement(nvSpPr, qn("p:nvPr"))
    spPr = etree.SubElement(sp, qn("p:spPr"))
    xfrm = etree.SubElement(spPr, qn("a:xfrm"))
    off = etree.SubElement(xfrm, qn("a:off"))
    off.set("x", str(x))
    off.set("y", str(y))
    ext = etree.SubElement(xfrm, qn("a:ext"))
    ext.set("cx", str(DOT_DIAMETER_EMU))
    ext.set("cy", str(DOT_DIAMETER_EMU))
    geom = etree.SubElement(spPr, qn("a:prstGeom"))
    geom.set("prst", "ellipse")
    etree.SubElement(geom, qn("a:avLst"))
    fill = etree.SubElement(spPr, qn("a:solidFill"))
    clr = etree.SubElement(fill, qn("a:srgbClr"))
    clr.set("val", colour)
    ln = etree.SubElement(spPr, qn("a:ln"))
    ln.set("w", "0")
    lf = etree.SubElement(ln, qn("a:solidFill"))
    lclr = etree.SubElement(lf, qn("a:srgbClr"))
    lclr.set("val", colour)
    txBody = etree.SubElement(sp, qn("p:txBody"))
    etree.SubElement(txBody, qn("a:bodyPr"))
    etree.SubElement(txBody, qn("a:lstStyle"))
    p = etree.SubElement(txBody, qn("a:p"))
    etree.SubElement(p, qn("a:endParaRPr"))
    return sp


def inject_chrome(sp_tree, card, next_id_start: int) -> None:
    card_off = shape_bbox(card)[:2]
    idx = list(sp_tree).index(card)
    for i, (left, colour) in enumerate(zip(DOT_LEFT_OFFSETS, DOT_COLOURS)):
        sp_tree.insert(idx + 1 + i, make_dot(next_id_start + i, card_off, left, colour))


def make_run(colour: str, italic: bool, text: str, size: str):
    r = etree.Element(qn("a:r"))
    rPr = etree.SubElement(r, qn("a:rPr"))
    rPr.set("lang", "en-US")
    rPr.set("sz", size)
    rPr.set("dirty", "0")
    if italic:
        rPr.set("i", "1")
    sf = etree.SubElement(rPr, qn("a:solidFill"))
    sc = etree.SubElement(sf, qn("a:srgbClr"))
    sc.set("val", colour)
    for tag in ("a:latin", "a:ea", "a:cs"):
        f = etree.SubElement(rPr, qn(tag))
        f.set("typeface", CODE_FONT)
        f.set("pitchFamily", "34")
        f.set("charset", "0")
    t = etree.SubElement(r, qn("a:t"))
    t.text = text
    return r


def rebuild_text_frame(text_sp, lines, size: str) -> None:
    txBody = text_sp.find("p:txBody", NS)
    for p in txBody.findall("a:p", NS):
        txBody.remove(p)
    for line in lines:
        p = etree.SubElement(txBody, qn("a:p"))
        pPr = etree.SubElement(p, qn("a:pPr"))
        pPr.set("marL", "0")
        pPr.set("indent", "0")
        etree.SubElement(pPr, qn("a:buNone"))
        merged: list[list] = []
        for colour, italic, chunk in line:
            if merged and merged[-1][0] == colour and merged[-1][1] == italic:
                merged[-1][2] += chunk
            else:
                merged.append([colour, italic, chunk])
        for colour, italic, chunk in merged:
            p.append(make_run(colour, italic, chunk, size))
        end = etree.SubElement(p, qn("a:endParaRPr"))
        end.set("lang", "en-US")
        end.set("sz", size)
        end.set("dirty", "0")


def shift_text_down(text_sp, delta: int) -> None:
    off = text_sp.find(".//a:xfrm/a:off", NS)
    if off is not None:
        off.set("y", str(int(off.get("y")) + delta))


def grow_card(card, delta: int) -> None:
    ext = card.find("p:spPr/a:xfrm/a:ext", NS)
    off = card.find("p:spPr/a:xfrm/a:off", NS)
    if ext is None or off is None:
        return
    cy = int(ext.get("cy"))
    y = int(off.get("y"))
    if y + cy + delta > SLIDE_BOTTOM_LIMIT:
        delta = max(0, SLIDE_BOTTOM_LIMIT - (y + cy))
    ext.set("cy", str(cy + delta))


def card_has_non_code_sibling_above(sp_tree, card, code_sp) -> bool:
    """True if any other shape sits above code_sp and within the card's x-span."""
    c_bb = shape_bbox(card)
    t_bb = shape_bbox(code_sp)
    if c_bb is None or t_bb is None:
        return False
    cx, cy, ccx, _ = c_bb
    tx, ty, _, _ = t_bb
    for sp in sp_tree.findall("p:sp", NS):
        if sp is card or sp is code_sp:
            continue
        bb = shape_bbox(sp)
        if bb is None:
            continue
        x, y, _, _ = bb
        if cx <= x <= cx + ccx and cy <= y < ty:
            if sp.find("p:txBody/a:p/a:r/a:t", NS) is not None:
                return True
    return False


def extract_text_and_size(text_sp) -> tuple[str, str]:
    lines, size = [], "1000"
    for p in text_sp.findall("p:txBody/a:p", NS):
        buf = []
        for r in p.findall("a:r", NS):
            rPr = r.find("a:rPr", NS)
            if rPr is not None and rPr.get("sz"):
                size = rPr.get("sz")
            t = r.find("a:t", NS)
            if t is not None and t.text:
                buf.append(t.text)
        lines.append("".join(buf))
    return "\n".join(lines), size


# --- main -------------------------------------------------------------------
def process_slide(slide, slide_num: int) -> int:
    sp_tree = slide.shapes._spTree
    code_shapes = [sp for sp in sp_tree.findall("p:sp", NS) if is_code_shape(sp)]
    if not code_shapes:
        print(f"  slide{slide_num}: no code shapes found — skipping")
        return 0
    next_id = max_cnvpr_id(sp_tree) + 1
    done = 0
    for text_sp in code_shapes:
        bb = shape_bbox(text_sp)
        if bb is None:
            continue
        card = find_backing_card(sp_tree, bb)
        if card is None:
            print(f"  slide{slide_num}: code block has no backing card — skipped")
            continue
        code, size = extract_text_and_size(text_sp)
        lexer = pick_lexer(code)
        lang = "JSON" if isinstance(lexer, JsonLexer) else "C#"
        lines = list(tokenize_lines(code, lexer))
        rebuild_text_frame(text_sp, lines, size)
        restyle_card(card)
        shared = card_has_non_code_sibling_above(sp_tree, card, text_sp)
        chrome = "no chrome (shared card)" if shared else "chrome"
        if not shared:
            shift_text_down(text_sp, TOP_SHIFT_EMU)
            grow_card(card, TOP_SHIFT_EMU)
            inject_chrome(sp_tree, card, next_id)
            next_id += 3
        done += 1
        print(f"  slide{slide_num}: restyled {lang} ({len(lines)} lines @ sz={size}) {chrome}")
    return done


def main() -> None:
    if not INPUT.exists():
        raise SystemExit(f"not found: {INPUT}")
    prs = Presentation(str(INPUT))
    total_blocks = 0
    slides_touched = 0
    for idx in TARGET_SLIDES:
        if idx < 1 or idx > len(prs.slides):
            print(f"  slide{idx}: out of range (deck has {len(prs.slides)})")
            continue
        count = process_slide(prs.slides[idx - 1], idx)
        if count:
            slides_touched += 1
            total_blocks += count
    prs.save(str(OUTPUT))
    print(f"\nwrote {OUTPUT}")
    print(f"{slides_touched} slide(s), {total_blocks} code block(s) restyled")


if __name__ == "__main__":
    main()
