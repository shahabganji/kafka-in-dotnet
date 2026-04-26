---
name: squer-brand-slide
description: >
  Applies the SQUER brand voice and visual design system to one or more slides in a PowerPoint
  presentation (.pptx). Use this skill whenever I asks to apply brand design to slides,
  "SQUER-ify" a deck, fix slides that look off-brand, apply brand-design-system.md to a
  presentation, or rebrand individual slides. Also triggers on: "apply brand voice to slide",
  "SQUER design on presentation", "redesign slide to match SQUER design", "restyle slide",
  "make this slide on-brand", "apply brand-design-system to slide X", "can you apply the SQUER
  design", or whenever a PPTX file and a mention of branding, design, or "SQUER design" appear
  together. Works with local PPTX paths, SharePoint URLs, and PowerPoint Add-in contexts
  (Office.js / edit_slide_xml workflow).
---

# SQUER Brand Slide Skill

Transforms unbranded or off-brand PowerPoint slides into polished SQUER-branded slides using
the official SQUER design system and brand voice guidelines.

## Quick Start

1. Read `references/brand-design-system.md` — single source of truth for colors, fonts, layouts
2. Get the slide content (file path, SharePoint URL, or Add-in context)
3. Analyse content → pick the right SQUER slide type
4. Build the branded slide (pptxgenjs or Office.js depending on context)
5. QA visually — assume first render has problems

---

## Step 1 — Read the Brand Design System

**Always start here.** Read `references/brand-design-system.md` in full before writing any code.

The critical values you need to internalize (verified from real SQUER decks):

| Element | Value |
|---|---|
| Background | `#2C3747` (NOT `#222B38`) |
| Card fill | `#2B3646` |
| Cyan primary | `#07B1EB` (also valid: `#1EAEE9`, `#00B0F0`) |
| Headline font | **Museo Sans 900** (NOT Arial Black) |
| Body font | **Museo Sans 300** |
| Footer font | Calibri (only exception) |
| Layout | LAYOUT_WIDE = **13.33" × 7.5"** (NOT 10" × 5.625") |

---

## Step 2 — Get the Slide Content

### Local PPTX file
```bash
python -m markitdown path/to/presentation.pptx
```

### SharePoint URL
Search with `sharepoint_search`, then call `read_resource` with the file URI to get text.

### PowerPoint Add-in
Use `list_slide_shapes` + `verify_slide_visual` to see the current state. No file extraction needed.

### Multi-slide decks
If the whole deck needs branding, work slide by slide. Prioritize the cover and first content
slide to establish the pattern, then apply to the rest. For a deck with 15+ slides, ask me
which slides matter most — branding every slide in one go risks quality drift.

---

## Step 3 — Map Content to SQUER Slide Type

Pick the best-fitting layout from the design system. The model should understand the *content
structure*, not just keywords — a list of 6 items with descriptions is "Numbered List Rows"
regardless of whether the items are about AI, compliance, or coffee machines.

| Content structure | → SQUER Slide Type |
|---|---|
| Title + tagline + date + logo | **Cover** |
| One big section title, maybe a subtitle | **Section Divider** |
| One bold thesis sentence, maybe a paragraph below | **Statement / Belief** |
| 4–8 big numbers with short labels | **Stats (Cyan Tiles)** |
| Exactly 3 parallel concepts with equal weight | **3-Card Layout** |
| 3–7 items, each with a title + description | **Numbered List Rows** |
| Steps or phases in sequence (1→2→3) | **Phase Flow** |
| Two things compared side by side | **Two-Column Comparison** |
| Customer logos, case study names | **Client Reference** |
| A quote attributed to a person | **Quote / Testimonial** |
| 4 capabilities or services | **Services 2×2 Grid** |
| Pricing, timeline, commercial offer | **Offer / Proposal** |
| Unclear or mixed content | **Numbered List Rows** (safest default) |

---

## Step 4 — Apply Brand Voice to Text

The SQUER voice is **technical, confident, and outcome-oriented** — like a senior consultant
who respects the audience's intelligence. Review and tighten the text before building.

### Before/After Examples

**❌ Before:** "We can help you improve your development processes by adopting modern AI tools."
**✅ After:** "AI-augmented development — measurably faster, demonstrably better."

**❌ Before:** "Our team has a lot of experience in helping companies with their digital transformation journey."
**✅ After:** "12+ years enabling enterprise transformation. 94% of clients come back."

**❌ Before:** "It's really important that governance policies are clearly defined."
**✅ After:** "Clear governance prevents token sprawl and secures compliance."

### Rules

- **Cut filler** — remove "sehr", "wirklich", "einfach", "a lot of", "really"
- **Active voice** — "We enable teams" not "Teams are enabled by us"
- **Lead with outcome** — put the result or insight first, then the how
- **Section labels in ALL CAPS** with letter-spacing for section tags
- **Cyan highlights** — pick 1–3 keywords per slide for Cyan, rest stays White
- **One idea per bullet** — if a bullet wraps to 2+ lines, split it

---

## Step 5 — Build the Branded Slide

### Context detection

Two workflows exist — pick the right one:

| Context | How to tell | Workflow |
|---|---|---|
| **Cowork / CLI / File-based** | User provides a .pptx file or SharePoint URL | Use **pptxgenjs** (this section) |
| **PowerPoint Add-in** | Tools like `edit_slide_xml`, `execute_office_js` are available | Use **Office.js** (next section) |

### pptxgenjs Workflow

The design system `references/brand-design-system.md` contains a complete boilerplate with
helper functions (`newSlide`, `sectionLabel`, `headline`, `body`, `card`, `footer`).
Copy the boilerplate constants and helpers into your script — don't reinvent color names
or position values.

### Museo Sans Font Handling

Museo Sans is SQUER's brand font but is not a standard system font. Handle this:

1. **Always specify it** — use `fontFace: 'Museo Sans 900'` / `'Museo Sans 300'`
2. **When rendering locally** (LibreOffice for QA), the font may fall back to Calibri — this
   is expected and doesn't mean the PPTX is wrong. PowerPoint on my machine has Museo Sans.
3. **Never substitute Arial Black** just because Museo Sans doesn't render in your preview —
   the PPTX stores the font name, and it will render correctly on the target machine.

### Complete Example — Numbered List Rows

This is the most common slide type. Here's a full working script:

```javascript
const pptxgen = require("pptxgenjs");
const pptx = new pptxgen();
pptx.layout = 'LAYOUT_WIDE'; // 13.33" × 7.5"

const C = {
  bg: '2C3747', card: '2B3646', white: 'FFFFFF',
  cyan: '07B1EB', muted: '8899AA'
};

const slide = pptx.addSlide();

// Background
slide.addShape(pptx.shapes.RECTANGLE, {
  x: 0, y: 0, w: '100%', h: '100%', fill: { color: C.bg }
});

// Section Label
slide.addText('BEST PRACTICE', {
  x: 0.4, y: 0.3, w: 8, h: 0.25,
  fontSize: 10, bold: true, color: C.cyan,
  charSpacing: 4, fontFace: 'Museo Sans 900'
});

// Headline (with Cyan highlight on key word)
slide.addText([
  { text: 'KI-Einsatz im ', options: { color: C.white } },
  { text: 'Enterprise', options: { color: C.cyan } },
  { text: ' IT Kontext', options: { color: C.white } },
], {
  x: 0.4, y: 0.6, w: 12.5, h: 0.7,
  fontSize: 32, bold: true, fontFace: 'Museo Sans 900'
});

// Numbered rows
const items = [
  { title: 'Code Explanation', desc: 'Make complex code and business logic understandable' },
  { title: 'Auto Documentation', desc: 'Generate documentation directly from repositories' },
  { title: 'Implementation Plans', desc: 'Derive structured plans from Jira tickets' },
];

items.forEach((item, i) => {
  const y = 1.6 + i * 1.5;
  // Card background
  slide.addShape(pptx.shapes.RECTANGLE, {
    x: 0.4, y, w: 12.5, h: 1.3, fill: { color: C.card }
  });
  // Left cyan stripe
  slide.addShape(pptx.shapes.RECTANGLE, {
    x: 0.4, y, w: 0.05, h: 1.3, fill: { color: C.cyan }
  });
  // Number circle
  slide.addShape(pptx.shapes.OVAL, {
    x: 0.65, y: y + 0.3, w: 0.55, h: 0.55, fill: { color: C.cyan }
  });
  slide.addText(`${i + 1}`, {
    x: 0.65, y: y + 0.3, w: 0.55, h: 0.55,
    fontSize: 16, bold: true, color: C.bg, align: 'center',
    valign: 'middle', fontFace: 'Museo Sans 900'
  });
  // Title + description
  slide.addText(item.title, {
    x: 1.4, y: y + 0.15, w: 11, h: 0.45,
    fontSize: 14, bold: true, color: C.white, fontFace: 'Museo Sans 900'
  });
  slide.addText(item.desc, {
    x: 1.4, y: y + 0.6, w: 11, h: 0.5,
    fontSize: 12, color: C.white, fontFace: 'Museo Sans 300'
  });
});

// SQUER Wordmark
slide.addText('SQUER', {
  x: 11.9, y: 7.0, w: 1.2, h: 0.35,
  fontSize: 20, bold: true, color: C.white,
  fontFace: 'Museo Sans 900', align: 'right', margin: 0
});

pptx.writeFile({ fileName: 'slide_branded.pptx' });
```

### SQUER Logo Embedding

The SQUER logo is an embedded raster image in all real decks — not text or SVG.
To include it in a pptxgenjs slide, extract it from any existing SQUER deck:

```bash
# Extract logo image from a reference deck
mkdir -p /tmp/squer_media
unzip -o "reference_deck.pptx" "ppt/media/*" -d /tmp/squer_media/
ls /tmp/squer_media/ppt/media/  # find the logo file (usually image1.jpg or image2.png)
```

Then embed in pptxgenjs:
```javascript
slide.addImage({
  path: '/tmp/squer_media/ppt/media/image1.jpg',
  x: 0.3, y: 0.2, w: 1.8, h: 0.5
});
```

If no reference deck is available, use the text wordmark as fallback (already in the boilerplate).

---

## Step 6 — Visual QA

Convert to images and inspect. Assume there are problems — your job is to find them.

```bash
# Convert PPTX → PDF → JPG (works in any session)
python -c "
import subprocess, sys
subprocess.run(['libreoffice', '--headless', '--convert-to', 'pdf', 'slide_branded.pptx'], check=True)
" 2>/dev/null || soffice --headless --convert-to pdf slide_branded.pptx
rm -f slide-*.jpg
pdftoppm -jpeg -r 150 slide_branded.pdf slide
ls -1 "$PWD"/slide-*.jpg
```

Check for:
- Text overflow or cut off at edges
- Overlapping elements
- Cyan accent on correct keywords (not too many, not too few)
- SQUER wordmark present bottom-right
- Section label in ALL CAPS at top-left
- No leftover placeholder text
- Contrast: white text on dark background, dark text on cyan tiles

If a subagent is available, spawn it for visual QA — fresh eyes catch things you'll miss.

Note: Museo Sans may render as Calibri in the LibreOffice preview. That's a rendering
limitation, not a bug in the PPTX — it will display correctly in PowerPoint.

---

## Office.js In-Presentation Workflow (PowerPoint Add-in Context)

When running inside a PowerPoint Add-in (e.g. Claude for PowerPoint), pptxgenjs is **not available**.
Slides are edited directly via `edit_slide_xml` and `execute_office_js`. This workflow applies to
all requests like "make slide X look better" from within a running PowerPoint session.

### Recommended sequence

```
1. list_slide_shapes + verify_slide_visual   → understand current state
2. Write the layout plan (exact positions)   → before any code
3. edit_slide_xml                            → full rebuild (remove old, add new)
4. execute_office_js                         → fine-tune positions/sizes
5. verify_slide_visual                       → visual check
6. If issues remain: one surgical fix        → max 2 iterations total
```

### Rule 1 — Always look before you rebuild

Call `verify_slide_visual` **first**. It shows what's already working and what needs fixing —
preventing unnecessary full rebuilds of slides that only need minor polish.

### Rule 2 — Write the layout plan before the first tool call

Before writing any code, calculate and note exact positions in points:

```
Section Label : y=25pt,  h=16pt
Headline      : y=44pt,  h=56pt
Top Cards (3) : y=108pt, h=82pt  — cW = (910 - 2×10) / 3 = 296pt
Bottom Cards  : y=202pt, h=82pt  — bW = (910 - 10) / 2 = 450pt
Footer        : y=296pt, h=18pt
Wordmark      : x=898pt, y=516pt
```

Calculate widths before coding, never guess. Iterative guessing costs time and tokens.

### Rule 3 — Calculate card height dynamically

```
card_height = accent_bar(5pt) + padding_top(12pt) + lines × line_height + padding_bottom(10pt)

1 title (13pt) + 2 body lines (11pt): 5+12+13+11+11+10 = 62pt → use 70pt
1 title + label + 2 body lines:       5+12+10+13+11+11+10 = 72pt → use 82pt
```

### Rule 4 — Hardcode namespace URIs in template strings

Template strings with namespace variables break the DOMParser:

```javascript
// ❌ BREAKS
const xml = `<p:sp xmlns:p="${NS_P}">...</p:sp>`;

// ✅ WORKS
const xml = `<p:sp xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main">...</p:sp>`;
```

Alternatively, use DOM methods (`createElementNS`, `setAttribute`, `appendChild`).

### Rule 5 — Two-stage build: XML → Office.js

```
Stage 1: edit_slide_xml    → structure, content, colors
Stage 2: execute_office_js → position fine-tuning (.left, .top, .width, .height)
```

Office.js position corrections are more reliable than OOXML EMU coordinates.

### Rule 6 — Check for existing background before setting

```javascript
const bgEl = cSld.getElementsByTagNameNS(
  "http://schemas.openxmlformats.org/presentationml/2006/main", "bg"
)[0];
if (!bgEl) { /* insert full <p:bg> */ } else { /* update <a:solidFill> only */ }
```

### Rule 7 — Verify shapes immediately after rebuild

After `edit_slide_xml`, call `execute_office_js` with `shapes.load` to list all shapes by name
and position. This catches creation errors before you start fixing things that aren't there.

### Rule 8 — Maturity Levels Slides

Use `references/maturity-layer-examples.pptx` as the geometric source of truth — never recreate the pyramid in pptxgenjs (the shadows, glow, and stepped stack are not reproducible).

Follow the 9-step recipe in `references/maturity-slide-recipe.md`. Copy `references/apply-maturity-slide.template.js` into your build pipeline as your starting point — it handles placeholder conversion, off-screen pic stripping, dark-background injection, SQUER wordmark, cyan normalization, per-level brand colouring, shape removal for reduced layer counts, connector recomputation, and (optionally) Rise Up per-layer entrance animation.

**Supported layer counts: 2, 3, 4, 5.** Bookends (top apex + bottom entry) are fixed — when reducing the count you drop from the **middle**, never from a bookend. The template's `KEEP_BY_N` map and `LAYOUTS` tables handle the shape IDs and EMU positions for each N automatically; you only edit four blocks in the template: paths, slide markers, the `LAYERS` array, and the `ADD_ANIMATION` boolean.

Six or more tiers → switch to Numbered List Rows instead. The pyramid doesn't scale past 5 (slivers shrink below eye discrimination and cards run out of vertical space).

**Integer EMU coordinates.** OOXML requires all coordinates to be integers. `CARD_CY / 2` produces 438187.5 — PowerPoint silently drops fractional values to 0, making connectors invisible. The template's `computeConnector` uses `Math.round()` on all midpoint calculations. If you modify the geometry code, always round.

**Connector z-order.** After building the slide, move all `<p:cxnSp>` blocks to the end of `<p:spTree>`. OOXML z-order = document order; without this, the top-tier connector renders behind the pyramid stack. The template handles this automatically (step 9.5).

**Orphan media relationships.** Stripping `<p:pic>` (step 3) leaves a dangling `<Relationship>` in the slide's `_rels` pointing to `../media/image1.png`. If the target deck doesn't carry that file, PowerPoint shows a "needs repair" dialog. The template cleans this up in `main()` after writing the slide XML. If you write a custom pipeline, strip any `<Relationship>` whose `Target` contains `/media/` from the replaced slide's rels file.

**Animation.** Set `ADD_ANIMATION = true` in the template to reveal each layer on its own click, bottom-up. The entrance is **Rise Up** (`presetID="22" presetSubtype="4"` with `filter="wipe(down)"`) — *not* the Wipe preset. See recipe §8 for the per-layer click grouping structure (each group in its own `<p:par>` with indefinite delay) and the `animBg="1"` requirement on every `<p:bldP>`.

### Rule 9 — Code Block Slides (carbon.now.sh-style)

When a slide contains a multi-line monospace code snippet (C# / JSON / YAML / …) on a dark SQUER card and the ask is "make it look like carbon.now.sh" or "syntax-highlight the code", follow the recipe in `references/code-block-recipe.md`. Copy `references/apply-carbon-code-style.template.py` into your target repo (e.g. under `scripts/`), edit the three-line CONFIGURATION block (INPUT, OUTPUT, TARGET_SLIDES), and run it.

The script uses **python-pptx + Pygments + lxml** — this is *modifying* an existing deck, not building from scratch, so it's the right tool shape here (not pptxgenjs, which is for the new-slide workflows).

**Keep cards square.** Don't change `prstGeom prst="rect"` to `roundRect` on SQUER code cards — the card sits between a cyan/green label bar (PRODUCE / CONSUME / BEFORE / AFTER) above and often a footer bar below, all rectangular. Rounding the card leaves triangular cutouts at every corner where the shapes meet. The Carbon aesthetic comes from dark `#1E1E1E` background + VS Code Dark+ token colours + JetBrains Mono + optional traffic-light chrome; rounded corners are the one thing that actively conflicts with the SQUER layout.

**Detection heuristic.** A code block = a `<p:sp>` where **every `<a:r>` uses Consolas AND the frame has ≥3 paragraphs**. The "≥3 paragraphs" gate rejects inline annotations like `id: "evt-123"` that share the monospace font but aren't standalone code. An earlier "≥3 runs" heuristic caught a lot of false positives — paragraphs is the right gate.

**Shared cards skip chrome.** Some code cards contain a small language chip ("C#", "Connector JSON") above the code. Detect this with `card_has_non_code_sibling_above()` and skip the chrome dots + shift + grow on those blocks — otherwise the dots overlap the chip. The existing chip serves as a visual chrome substitute.

**Verification.** python-pptx rewrites every slide's XML on save (whitespace / attribute-order normalisation), so byte-level diffs show 100% of slides changed. Use canonical XML diff (`etree.tostring(method='c14n')`) to prove only your TARGET_SLIDES changed semantically. Render the PPTX via `soffice --headless --convert-to pdf` + PyMuPDF (`doc[n].get_pixmap()`) for visual spot-checks — direct `soffice --convert-to png` only renders page 1 of a multi-page PDF.


---

## Layout Safety Zones & Vertical Budget

Every SQUER slide has fixed chrome at the bottom. Content that bleeds into this zone causes
overlapping text, hidden elements, and visual clutter.

### The vertical zones

| Zone | y range (inches) | What lives here |
|---|---|---|
| Section label + headline | 0.30 – 1.70 | Always visible, never animated |
| **Content** | **1.70 – 6.90** | Tables, cards, code, callouts |
| Dead zone (buffer) | 6.90 – 7.00 | Nothing — visual breathing room |
| Deck chrome | 7.00 – 7.42 | SQUER wordmark (7.0–7.35) + Vienna footer (7.2–7.42) |

**Rule: the bottom edge of the last content element must be ≤ 6.90".**

### Vertical budget calculation

Before building any slide with stacked elements (rows, cards, strips), compute the total height:

```
total = (rows × rowH) + ((rows - 1) × gap) + calloutH + marginAboveCallout
available = 6.90 - contentStartY   (typically 6.90 - 1.70 = 5.20")
```

If `total > available`, either shrink rows, reduce gaps, or split into two slides.

### Common overflow scenarios

| Scenario | Root cause | Fix |
|---|---|---|
| Last row covers the SQUER wordmark | Too many rows × too-tall row height | Reduce `rowH` (0.72→0.65) or reduce `gap` (0.13→0.10) |
| Callout overlaps the footer strip | Callout positioned relatively (`y = lastRow.y + lastRow.h + gap`) and the gap pushed it past 6.90 | Use absolute positioning: `calloutY = 6.55` (fixed) |
| Code block + callout + footer strip stacked | Three elements in the y=6.0–7.2 range | Split content to a second slide |
| Text appears cut off / invisible | `anchor="ctr"` on a tall text box with short content — text renders in the vertical middle, and font substitution changes line wrapping | Use `anchor="t"` (top) for text strips and callouts |

### Font substitution and text anchoring

Museo Sans is not installed on every machine. When PowerPoint substitutes a fallback font, line
wrapping changes — a line that fit in Museo Sans may wrap differently in Calibri. Combined with
`anchor="ctr"` (center vertical alignment), this can push the first line of text out of the
visible area of a card.

**Rule:** For text strips, callouts, and multi-line labels, always use `anchor="t"` (top-aligned).
Reserve `anchor="ctr"` only for short, single-line labels in fixed-height cells (table headers,
chip labels, number circles).

---

## Merge Pipeline Patterns

When building a deck incrementally (v1 → v2 → … → vN), each version is produced by a
build script (pptxgenjs) + merge script (Python/lxml). These patterns prevent common corruption.

### In-place slide replacement

To replace a slide's content without changing its position in the deck:

1. Build the new slide as `slide1.xml` in a separate pptxgenjs output
2. Copy its media files into the base deck with **non-colliding names** (see below)
3. Overwrite `base["ppt/slides/slideN.xml"]` with the new content
4. Overwrite `base["ppt/slides/_rels/slideN.xml.rels"]` with the patched rels

The `sldIdLst` ordering in `presentation.xml` stays unchanged — the physical file is swapped.

### Media file collision handling

pptxgenjs names media files with dash-delimited patterns: `image-1-1.png`, `image-1-2.jpeg`.
The base deck uses numeric names: `image1.png`, `image2.png`.

When importing media from additions into the base:

```python
# Match ANY filename under ../media/, not just imageN.ext
m = re.match(r"\.\./media/(.+\.([A-Za-z0-9]+))$", target)
# Rename to imageN+1.ext to avoid collision
new_key = f"ppt/media/image{next_num}.{ext}"
# Patch the rels to point to the new name
rel.set("Target", f"../media/image{next_num}.{ext}")
```

Also ensure `[Content_Types].xml` has `<Default>` entries for every media extension imported
(e.g., `jpeg`, `svg` — `png` is usually already present).

### Slide-to-slide transition removal

pptxgenjs often adds `<p:transition spd="med"><p:fade/></p:transition>` to every slide.
To strip all transitions deck-wide:

```python
for name in base:
    if re.match(r"ppt/slides/slide\d+\.xml$", name):
        data = base[name]
        data = re.sub(rb"<p:transition\b[^>]*>.*?</p:transition>", b"", data, flags=re.DOTALL)
        data = re.sub(rb"<p:transition\b[^>]*/>", b"", data)
        base[name] = data
```

This leaves `<p:timing>` (within-slide animations) intact.

### Click-to-reveal animation injection

To make shapes appear on click (e.g., an "About Me" slide that reveals in stages):

1. Parse the slide XML, extract all shape `spid` values and their y-positions
2. Group shapes into click groups by position range (e.g., portrait group, name group, social strip)
3. Build a `<p:timing>` element with one `<p:par delay="indefinite">` per group
4. Each shape in a group gets a fade-in: `<p:set>` (visibility) + `<p:anim>` (opacity 0→1, dur=400ms)
5. First shape in each group: `nodeType="clickEffect"`; subsequent shapes: `nodeType="withEffect"`
6. Add a `<p:bldLst>` with `<p:bldP spid="N" grpId="0" animBg="1"/>` for every animated shape
7. Inject just before `</p:sld>`

Shapes to **never animate**: the background rectangle (y=0, full-slide), SQUER wordmark (y=7.0),
Vienna footer (y=7.2), section label (y≈0.3), and headline (y≈0.6).

### Post-build verification script

After every merge, run a shape-position audit to catch overflow:

```python
for name in base:
    if not re.match(r"ppt/slides/slide\d+\.xml$", name): continue
    root = etree.fromstring(base[name])
    for sp in root.iter():
        off = sp.find(f".//{NS_A}off")
        ext = sp.find(f".//{NS_A}ext")
        if off is None or ext is None: continue
        y = int(off.get("y", 0)) / 914400
        h = int(ext.get("cy", 0)) / 914400
        if y + h > 7.0 and y > 0.1:  # skip bg rect
            # Flag as potential overlap with chrome
```

---

## Common Mistakes to Avoid

| ❌ Don't do this | ✅ Do this instead |
|---|---|
| Background `#222B38` | `#2C3747` — verified from XML |
| Arial Black headlines | **Museo Sans 900** |
| Calibri for headlines/body | Museo Sans 900/300 (Calibri only for footer) |
| Cyan `#00B0E8` | `#07B1EB` primary |
| LAYOUT_16x9 (10" × 5.625") | **LAYOUT_WIDE (13.33" × 7.5")** |
| Positions from 10" templates | Recalculate for 13.33" width |
| Hardcoded card heights | Calculate from content + padding |
| Substituting fonts in preview | Keep Museo Sans in PPTX — it renders on target |
| Decorative underlines | Whitespace + section label |
| Centred body text | Left-aligned |
| Rebuild the maturity pyramid in pptxgenjs | Copy the reference XML and substitute text |
| Trust the reference slide's own background | Inject a `#2C3747` full-slide rectangle |
| Leave the reference's mixed cyans in place | Normalize every variant to the deck's chosen brand cyan |
| Drop the bottom (or top) layer when reducing the maturity count | Keep apex + entry bookends; drop a middle layer |
| Use the Wipe preset (`presetID="2"`) for "wipe from bottom" entrance | Use Rise Up: `presetID="22"`, `presetSubtype="4"`, `filter="wipe(down)"` |
| Wrap all layer groups under a single `<p:par>` with indefinite delay | Give each layer its own outer `<p:par>` so each reveals on a separate click |
| Filter animated shapes with `if (id <= 3) continue` on the maturity slide | Filter by shape *name* (`Title`, `Section Label`, `Text 52`, `Background`, `SQUER Wordmark`) — `id=3` is the Advanced tier |
| Fractional EMU in connector midpoints (`CARD_CY / 2 = 438187.5`) | `Math.round()` all midpoint calculations — OOXML requires integer coordinates; PowerPoint silently drops fractions to 0 |
| Connectors render behind pyramid tiers | Move all `<p:cxnSp>` to end of `<p:spTree>` after building — OOXML z-order = document order |
| "Needs repair" dialog after maturity slide injection | Strip orphan media `<Relationship>` entries from the replaced slide's `_rels` file (the `<p:pic>` is gone but its rel still points to `image1.png`) |
| Content bleeds past y=7.0" into the SQUER wordmark | Compute vertical budget upfront: `(rows × rowH) + gaps + callout ≤ available`. Content must end ≤ 6.90" |
| Text strip uses `anchor="ctr"` for long wrapped text | Use `anchor="t"` (top) — center anchor + font substitution can push first lines out of visible area |
| Callout positioned with `y = lastElement.y + h + gap` | Use **fixed** callout position (e.g., `y=6.55`) — relative positioning accumulates rounding errors across many rows |
| pptxgenjs media regex matches only `imageN.ext` | Match `../media/.+\.\w+` — pptxgenjs uses dash-delimited names like `image-1-1.png` |
| Slide replacement loses images | Copy media from additions with non-colliding names (`image{max+1}.ext`), patch rels targets, add `<Default>` content-type entries for new extensions |
| Fade transitions on every slide (pptxgenjs default) | Strip `<p:transition>` elements deck-wide after merge; leave `<p:timing>` (within-slide animations) intact |
| Content not visible until click on most slides | Old pptxgenjs slides have `<p:timing>` with 1-click-group that hides everything. Strip timing from content slides; keep only on intentionally animated slides |

---

## Dependencies

- `pptxgenjs` — `npm install pptxgenjs` (for file-based workflow)
- `markitdown` — `pip install "markitdown[pptx]"` (text extraction)
- LibreOffice — PDF conversion for visual QA
- Poppler (`pdftoppm`) — PDF to images
