# Code Block Slides — Recipe

This recipe explains how to take a SQUER slide that contains a
monospace code snippet (C# / JSON / YAML / bash …) and give it a
[carbon.now.sh](https://carbon.now.sh)-style treatment — dark code card,
per-token syntax highlighting, optional macOS traffic-light chrome —
**without breaking the surrounding SQUER layout**.

A ready-to-adapt Python script lives next to this file at
`apply-carbon-code-style.template.py`. Copy it into your target repo
(e.g. under a `scripts/` folder), edit the config block at the top, and
run it.

---

## 1. When to use this recipe

Reach for this treatment when a slide contains a **multi-line code
snippet** already rendered in monospace (typically Consolas 9–13pt,
white on `#1C2530`) and you want the code to look professional instead
of "just text". It is **not** for:

- A single-line inline snippet, function name, or path mention — those
  stay as regular monospace text with no chrome.
- Kafka header dumps, SQL result rows, config-as-table displays — those
  are data, not code. Restyling them as Carbon blocks makes them feel
  heavier than the surrounding slide.
- Pseudocode or schema sketches — leave them as plain monospace; syntax
  highlighting implies "this compiles" which pseudocode doesn't.

If in doubt, run the detection heuristic below against the slide and
count how many *true* code blocks come back.

---

## 2. Detecting code blocks on an existing slide

A SQUER code block is **two shapes**, not one:

1. A **backing card** — a `<p:sp>` with a solid dark fill (one of
   `#1C2530`, `#2B3646`, `#354358`) and `prstGeom prst="rect"`.
2. A **text shape** — a separate `<p:sp>` with `<a:noFill/>`, positioned
   slightly inside the card, whose every `<a:r>` declares
   `<a:latin typeface="Consolas"/>`. Each line of code is its own
   `<a:p>` with exactly one `<a:r>`.

**Heuristic for "is this a code block?"** (used in the template):

```python
def is_code_shape(sp) -> bool:
    paras = sp.findall("p:txBody/a:p", NS)
    if len(paras) < 3:            # reject single-line inline annotations
        return False
    for r in sp.findall(".//a:r", NS):
        latin = r.find("a:rPr/a:latin", NS)
        if latin is None or latin.get("typeface") != "Consolas":
            return False
    return True
```

The `≥3 paragraphs` gate is the one that does the heavy lifting — it
rejects inline annotations like `id: "evt-123"` that share the Consolas
font but aren't standalone code. An earlier version of this heuristic
used `≥3 runs`, and it caught a **lot** of false positives (every
`key: "value"` annotation has at least 3 runs).

**Find the backing card** by iterating `<p:sp>` on the slide, keeping
those whose `<a:solidFill>/<a:srgbClr>` matches `DARK_FILLS`, whose
bounding box contains the text shape, and picking the *smallest* such
card (tightest enclosure). If no card contains the text, skip — the
shape is inline monospace, not a code block.

---

## 3. Language detection

The slide XML doesn't tell you whether the code is C#, JSON, TypeScript,
etc. Use a small heuristic on the extracted plain text:

```python
def pick_lexer(text: str):
    stripped = text.lstrip()
    has_csharp = any(k in text for k in ("var ", "await ", "using var",
                                         "public ", "private "))
    if stripped.startswith(("{", "[", '"')) and not has_csharp:
        return JsonLexer()
    return CSharpLexer()
```

The `'"'` prefix matters — Kafka Connect / Debezium configs often show
up as JSON *fragments* (`"transforms": "outbox", …`) without enclosing
braces. Without the `'"'` guard, these get lexed as C# and render with
the wrong colour palette.

Extend this dict when adding YAML / bash / TypeScript support — the
same shape works (start-marker + keyword-blacklist).

---

## 4. The colour palette (VS Code Dark+)

Brand design system does **not** define a code-block palette. VS Code
Dark+ is a safe choice: it's what most .NET developers see daily, has
high contrast on SQUER's `#2C3747` slide background, and maps cleanly
onto Pygments' token hierarchy.

| Pygments token                                   | Hex       | Italic? |
|--------------------------------------------------|-----------|---------|
| `Comment.*`                                      | `#6A9955` | yes     |
| `Keyword.*`                                      | `#569CD6` | no      |
| `Literal.String.*`                               | `#CE9178` | no      |
| `Literal.Number.*`                               | `#B5CEA8` | no      |
| `Name.Class` / `Name.Namespace` / `Name.Builtin` | `#4EC9B0` | no      |
| `Name.Function` / `Name.Function.Magic`          | `#DCDCAA` | no      |
| `Name.Tag` / `Name.Attribute` (JSON keys)        | `#9CDCFE` | no      |
| fallback (`Operator`, `Punctuation`, `Text` …)   | `#D4D4D4` | no      |
| **Card background**                              | `#1E1E1E` | —       |

Dracula, One Dark, and SQUER-tinted One Dark also work — pick *one*
palette per deck for visual consistency. Don't mix themes slide-to-slide.

---

## 5. The rounded-corners trap

**Do not round the code card's corners.** It looks great in isolation
and catastrophic in context.

SQUER code slides almost always sandwich the code card between **square
label bars**: a cyan or green "PRODUCE / CONSUME / BEFORE / AFTER"
ribbon above, and often a "NuGet:…" / caption bar below. The instant
you change the card from `prstGeom prst="rect"` to `roundRect`, the
card bows inward at its corners and the adjacent square bars overhang
by a few pixels — producing visible triangular cutouts at every corner
where the two shapes meet.

Fixing this by rounding the bars too cascades changes across the whole
SQUER visual system. **Keep cards square.** The dark background, chrome
dots, syntax colours, and monospace font already carry the "Carbon"
aesthetic without the rounding.

If Carbon-like rounding is a hard requirement, use it only when the
code card stands alone (no adjacent bars) — otherwise accept square
corners as the brand-compatible compromise.

---

## 6. Chrome (traffic-light dots) — and when to skip them

The three macOS-style dots (`#FF5F56`, `#FFBD2E`, `#27C93F`) are added
as `prstGeom prst="ellipse"` shapes inserted into `<p:spTree>` directly
after the backing card (document order = z-order). Recommended sizing:

| Constant          | EMU    | ≈ inch |
|-------------------|--------|--------|
| Dot diameter      | 100 000| 0.10   |
| Top offset        |  55 000| 0.06   |
| Left offsets      | 80 000 / 230 000 / 380 000 | |

To fit the dots inside the card without colliding with the first code
line, also:

- **Shift the code text down** by `TOP_SHIFT_EMU = 220 000`
  (`<a:off y="…">` += delta) — keep `<a:ext cy="…">` unchanged so the
  text block extends downward into the grown card.
- **Grow the card height** by the same `TOP_SHIFT_EMU`. Cap growth at
  `y + cy ≤ ~6 450 000` so the card doesn't plough through the SQUER
  footer at the bottom of the slide.

### Skip chrome when the card is **shared**

Some SQUER code cards contain a secondary text shape above the code
itself — a small "C#" / "Connector JSON" language chip, or a section
label. Adding chrome in the card's top strip then overlaps that chip.

Detect this and skip chrome (and skip the shift + grow) when:

```python
def card_has_non_code_sibling_above(sp_tree, card, code_sp) -> bool:
    cx, cy, ccx, _ = shape_bbox(card)
    tx, ty, _, _   = shape_bbox(code_sp)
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
```

The existing language chip then visually replaces the chrome — it still
signals "this is code" without fighting other shapes on the card.
Expect roughly 1 in 3 code blocks to hit this case on a real SQUER deck.

---

## 7. Rebuilding the text frame

Original SQUER code shapes use one `<a:p>` per line, one `<a:r>` per
line. To syntax-highlight, replace every `<a:p>` in the frame: clear
them all, then for each tokenised line emit one `<a:p>` with:

- A minimal `<a:pPr marL="0" indent="0"><a:buNone/></a:pPr>`.
- One `<a:r>` per **coalesced** token run. Coalesce consecutive tokens
  that share the same (colour, italic) pair — Pygments produces a lot
  of tiny sub-tokens, and emitting a run per micro-token bloats the XML
  4–5× for no visual benefit.
- A trailing `<a:endParaRPr sz="…" lang="en-US" dirty="0"/>` so empty
  paragraphs (blank lines) render at the correct line height.

Each run's `<a:rPr>` carries:

```xml
<a:rPr lang="en-US" sz="{orig_size}" dirty="0" i="{1 if comment else ''}">
  <a:solidFill><a:srgbClr val="{hex}"/></a:solidFill>
  <a:latin typeface="JetBrains Mono" pitchFamily="34" charset="0"/>
  <a:ea    typeface="JetBrains Mono" pitchFamily="34" charset="0"/>
  <a:cs    typeface="JetBrains Mono" pitchFamily="34" charset="0"/>
</a:rPr>
```

Preserve the **original font size** (`sz=` attribute) read from the
first `<a:rPr>` in the shape — SQUER code blocks vary between 9pt and
13pt depending on line count, and forcing a single size breaks layouts
that were hand-tuned.

---

## 8. Font choice

Brand design system is silent on monospace. **Use JetBrains Mono** as
primary, Consolas as fallback — they share metrics closely enough that
layouts survive a substitution on a presenter machine without the font
installed.

Set it on `<a:latin>`, `<a:ea>`, and `<a:cs>` so every East-Asian or
complex-script fallback still lands on the mono face. Keep
`pitchFamily="34"` (roman + fixed pitch) — this is what Consolas used
originally and what Office uses to pick a reasonable substitute.

If the deck ships to unknown machines, embed JetBrains Mono via
PowerPoint → *File → Options → Save → Embed fonts in the file*. This
adds ~400KB to the deck and is worth it.

---

## 9. Why Python + python-pptx, not pptxgenjs

Unlike the maturity-slide recipe (which *builds* a slide from scratch
with pptxgenjs), this recipe *modifies existing slides*. python-pptx
plus direct lxml manipulation is the right shape of tool for this:

- **Per-run colour control** — python-pptx exposes the underlying
  `lxml.etree` element tree; we can emit arbitrary `<a:r>` children
  with per-token `<a:solidFill>`. pptxgenjs doesn't model existing
  deck shapes, only its own in-memory builder.
- **Leave other slides alone** — loading a deck with `Presentation()`
  and saving it without touching non-target slides preserves the rest
  of the deck. Note: python-pptx rewrites every slide's XML on save
  (whitespace / attribute-order normalisation), so a **byte diff** of
  `ppt/slides/slideN.xml` against the original will show 100% of slides
  changed. Use a **canonical XML diff** instead:

  ```python
  from lxml import etree
  a = etree.tostring(etree.parse(str(before_path)), method='c14n')
  b = etree.tostring(etree.parse(str(after_path)), method='c14n')
  assert (a == b) or slide_is_target
  ```

  A correct run reports exactly `len(TARGET_SLIDES)` semantically
  different slides and zero drift on the rest — confirming no
  collateral edits.
- **Pygments is a Python library** with no JS equivalent that handles
  both C# and JSON cleanly out of the box.

---

## 10. Visual verification

LibreOffice-as-server + PyMuPDF is the reliable path:

```bash
soffice --headless --convert-to pdf --outdir /tmp/preview my-deck.pptx
```

```python
import fitz
doc = fitz.open('/tmp/preview/my-deck.pdf')
for n in target_slides:
    doc[n - 1].get_pixmap(dpi=120).save(f'/tmp/preview/slide{n}.png')
```

Direct `soffice --convert-to png` only renders page 1 of a multi-page
PDF — don't bother. `pdftoppm` works too if poppler is installed, but
PyMuPDF is one `pip install pymupdf` away in any existing venv.

Read the rendered PNGs back with the Read tool (Claude Code) or an
image viewer and specifically check:

- Square card corners meet the adjacent label bars cleanly — no
  triangular cutouts peeking through.
- Code doesn't overflow the card's bottom edge into a caption.
- Comments render italic green, strings salmon, keywords blue.
- Chrome dots, where present, don't overlap any other shape.
- The slide's *non-code* content (title, section label, footnotes) is
  unchanged.

---

## 11. Known limitations

- **Pygments token granularity.** Interpolated strings and verbatim
  strings in C# emit many sub-tokens; the coalescing step in §7 is
  load-bearing, not optional.
- **JSON-embedded-JSON.** Outbox events sometimes carry a JSON string
  whose value is itself serialised JSON (`"payload": "{\"tier\":\"Premium\"}"`).
  Pygments leaves the inner string as one `String.Double` token — it
  renders as one salmon blob, same as Carbon. Don't try to re-lex the
  string contents; the readability cost isn't worth it.
- **Method-call highlighting.** Pygments' `CSharpLexer` colours method
  *declarations* but leaves call sites as plain `Name` (→ fallback
  grey). VS Code itself only highlights call sites via semantic tokens.
  Accept the gap rather than pattern-matching `.FooBar(` manually.
- **Font substitution on the audience machine.** If JetBrains Mono is
  absent and Consolas isn't either, Office picks whatever it picks.
  Embed the font (§8) for public-facing decks.

---

## 12. Minimum viable script structure

Follow `apply-carbon-code-style.template.py` — the five moving pieces
are:

1. **Config block** — `INPUT`, `OUTPUT`, `TARGET_SLIDES`, the palette,
   and chrome constants.
2. **`is_code_shape` + `find_backing_card`** — identifies what to
   restyle.
3. **`pick_lexer` + `tokenize_lines` + `colour_for`** — Pygments wiring.
4. **`rebuild_text_frame` + `restyle_card` + `make_run`** — the XML
   mutation itself.
5. **`inject_chrome` + `shift_text_down` + `grow_card` +
   `card_has_non_code_sibling_above`** — optional chrome, with the
   shared-card escape hatch.

Keep `TARGET_SLIDES` explicit (1-based indices). "Find all code slides
automatically" is appealing but the Consolas heuristic has enough edge
cases that you want a human in the loop for which slides to restyle.
