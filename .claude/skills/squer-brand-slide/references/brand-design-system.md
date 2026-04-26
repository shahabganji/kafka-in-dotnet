# SQUER Design System — PPTX Reference
*Fully revised April 2026*
*Extracted from master template + 13 real SQUER presentations (2024–2026)*
*Values verified directly from PPTX XML + theme*

---

## Slide Format

| Property | Value |
|---|---|
| Format | Widescreen 16:9 |
| Size | 13.33" × 7.5" (33.86 × 19.05 cm) |
| EMU | 12,192,000 × 6,858,000 |
| pptxgenjs | `pptx.layout = 'LAYOUT_WIDE'` |

---

## Color Palette

### Mandatory Colors (used in every presentation)

| Name | Hex | Usage |
|---|---|---|
| **Background Dark** | `#2C3747` | Primary background of all dark slides — *verified from XML* |
| **Background Card** | `#2B3646` | Cards, rows, secondary surfaces on dark slides |
| **Background Card Mid** | `#354358` | Third level, nested cards |
| **White** | `#FFFFFF` | All headlines + body text on dark slides |
| **Near-Black** | `#100000` | Dark text elements, icon fills on light surfaces |

### Accent Colors (Cyan Family)

The SQUER cyan comes in three permitted variants — all are correct and used in real decks:

| Name | Hex | Usage |
|---|---|---|
| **Cyan Primary** | `#07B1EB` | Standard accent in client decks (most common variant) |
| **Cyan Theme** | `#1EAEE9` | Official theme definition; equivalent to Primary |
| **Cyan Bright** | `#00B0F0` | Older decks + stats tiles, technical context |
| **Cyan Light** | `#27AAE1` | Lighter variant for subheadings / highlights |
| **Cyan Pale** | `#71D5FF` | Only for data visualization and chart fills |

> **Rule:** Use one cyan variant consistently per deck. Don't mix multiple variants on a single slide. `#07B1EB` is the safe default.

### Other Theme Colors

| Name | Hex | Usage |
|---|---|---|
| **Coral / Alert** | `#FF6A6A` | Warnings, critical points, risks |
| **Amber** | `#FFC000` | Highlights, time references, intermediate states |
| **Green** | `#92D050` | Success, completed steps |
| **Orange Accent** | `#F26B43` | Available in the master (use sparingly) |

### Usage Rule
> Dark Background `#2C3747` dominates (~75%). Cyan is the primary accent. Coral + Amber are reserved for data visualization or emphasis — never as decorative elements.

---

## Typography

### Fonts

| Use | Font | Style |
|---|---|---|
| **All titles / headlines** | **Museo Sans 900** | Bold |
| **Body text, lists** | **Museo Sans 300** | Light |
| **Section labels** | **Museo Sans 900** | Bold, ALL CAPS |
| **Footer, captions** | Calibri | Regular (fallback when Museo isn't available) |

> ⚠️ **Museo Sans** is the unmistakable SQUER typography signature — verified from the XML of every client deck (14× Museo Sans 900 per slide, 6× Museo Sans 300).
> In pptxgenjs: `fontFace: 'Museo Sans 900'` for headlines, `fontFace: 'Museo Sans 300'` for body.
> If Museo Sans isn't installed, PowerPoint falls back to Calibri — visibly weaker.

### Font Sizes

| Element | Size | Font | Color |
|---|---|---|---|
| Cover title large | 40–48 pt | Museo Sans 900 | White / cyan for accent line |
| Section divider title | 54–64 pt | Museo Sans 900 | White |
| Slide headline | 28–36 pt | Museo Sans 900 | White |
| Section label (CAPS) | 10–11 pt | Museo Sans 900 | Cyan |
| Card title | 13–14 pt | Museo Sans 900 | White |
| Body text | 11–13 pt | Museo Sans 300 | White |
| Footer | 9–10 pt | Calibri | `#8899AA` or white/60% |
| Large statistic number | 40–52 pt | Museo Sans 900 | `#2C3747` on cyan OR cyan on dark |

---

## Two Background Worlds

### Dark (default — ~90% of all slides)
- Background: `#2C3747`
- Text: `#FFFFFF`
- Accents: cyan for highlights
- **Use for:** cover, section divider, all content slides, statement, cards

### Light (rare, specific layouts)
- Background: `#FFFFFF`
- Text: dark (`#2C3747`)
- Accents: cyan labels + icons
- **Use for:** "Building Business Value in Phases", offer/proposal with prices, diagram slides

---

## Logo & Branding

### SQUER Logo (graphic — embedded image)
The SQUER logo is used as an **embedded raster image** (JPEG/PNG) in every real deck — never as text or SVG.
- **Placement:** top-left on cover slides (~2" × 0.6")
- **Color:** white on dark background
- Extract from an existing SQUER deck:
  ```bash
  unzip -p "source.pptx" ppt/media/image1.* > squer_logo.jpg
  ```

### SQUER Wordmark — Text Version (for pptxgenjs)
When the logo image isn't available:
```js
slide.addText('SQUER', {
  x: 11.9, y: 7.0, w: 1.2, h: 0.35,
  fontSize: 20, bold: true, color: 'FFFFFF',
  fontFace: 'Museo Sans 900', align: 'right', margin: 0
});
```

### Footer (Client Slides)
```
SQUER Solutions GmbH  |  Althanstraße 4/3/63  |  1090 Vienna  |  Austria  |  office@squer.at
```
Or (Germany + Austria):
```
SQUER Solutions Deutschland GmbH  |  August-Everding-Str. 25  |  81671 Munich  |  SQUER Solutions GmbH  |  Althanstraße 4/3/63  |  1090 Vienna  |  Austria  |  office@squer.io
```
- Font: Calibri, 8–9 pt, white/60% or `#8899AA`
- Position (LAYOUT_WIDE): `{ x: 0.4, y: 7.2, w: 12.5, h: 0.22 }`

> ⚠️ **Coordinate note:** LAYOUT_WIDE = 13.33" × 7.5". Every position in this design system refers to that format.

---

## Slide Types

### 1. Cover Slide
**Use:** all client presentations

**Structure:**
- Background: `#2C3747`
- Top-left: SQUER logo (image, ~2" × 0.6")
- Tagline to the right of the logo (Museo Sans 900, 30pt):
  - "Enabling teams." — white
  - "Transforming landscapes." — white
  - "Digitizing businesses." — **cyan `#07B1EB`**
- Center: presentation title (40–48pt, Museo Sans 900, white)
- Date + context: 14pt, white/cyan
- Bottom: footer + SQUER wordmark

---

### 2. Section Divider
**Use:** chapter break

**Structure:**
- Background: `#2C3747`
- **Left edge:** cyan stripe, ~0.07" wide, full height
- Section label: CAPS, cyan, 10pt, letter-spacing, top-left
- Huge title: 54–64pt, Museo Sans 900, white

```js
slide.addShape(pptx.shapes.RECTANGLE, {
  x: 0, y: 0, w: 0.07, h: '100%',
  fill: { color: '07B1EB' }, line: { color: '07B1EB' }
});
slide.addText('SECTION LABEL', {
  x: 0.25, y: 0.8, w: 8, h: 0.3,
  fontSize: 10, bold: true, color: '07B1EB',
  charSpacing: 4, fontFace: 'Museo Sans 900'
});
slide.addText('Chapter Title', {
  x: 0.25, y: 1.3, w: 10, h: 3,
  fontSize: 60, bold: true, color: 'FFFFFF',
  fontFace: 'Museo Sans 900'
});
```

---

### 3. Statement / Belief Slide
**Use:** bold thesis, positioning

**Structure:**
- Background: `#2C3747`
- Section label top-left (CAPS, cyan, 10pt, Museo Sans 900)
- Large sentence (28–36pt) — keywords in cyan, the rest white
- Explanatory body text (12pt, Museo Sans 300, white)

**Examples:**
- "Becoming **AI-native** is not only a technology challenge."
- "**Numbers don't lie.** Some things just simply add up."

---

### 4. Stats Slide — Cyan Tile Variant
**Use:** numbers as evidence

**Structure:**
- Background: `#2C3747`
- Headline with cyan accent
- 6 tiles in a 2×3 grid — solid cyan `#07B1EB`
- Large number: 44pt, Museo Sans 900, **`#2C3747` (dark on cyan!)**
- Description: 11pt, Museo Sans 300, `#2C3747`

```js
const cardW = 4.04, cardH = 2.0;
// Tile grid: row 0 y=1.8, row 1 y=4.0 / col x: 0.4, 4.64, 8.88
slide.addShape(pptx.shapes.RECTANGLE, {
  x: cardX, y: cardY, w: cardW, h: cardH,
  fill: { color: '07B1EB' }, line: { color: '07B1EB' }
});
slide.addText('94%', {
  x: cardX, y: cardY + 0.1, w: cardW, h: 1.0,
  fontSize: 44, bold: true, color: '2C3747',
  align: 'center', fontFace: 'Museo Sans 900'
});
slide.addText('of our clients task us for follow-ups', {
  x: cardX, y: cardY + 1.1, w: cardW, h: 0.7,
  fontSize: 11, color: '2C3747', align: 'center', fontFace: 'Museo Sans 300'
});
```

---

### 5. Content Slide with 3 Cards
**Use:** 3 dimensions, 3 phases, 3 arguments

**Structure:**
- Background: `#2C3747`
- Section label + headline at the top
- 3 equal-width cards (`#2B3646`)
- Coloured top border (5px): cyan / coral / amber — or all cyan
- Card title: Museo Sans 900, 13pt, white
- Card body: Museo Sans 300, 11pt, white

```js
const CARD_ACCENT = ['07B1EB', 'FF6A6A', 'FFC000'];
const cardW = 4.04; // (13.33 - 0.4 - 0.4 - 2×0.2) / 3
[0, 1, 2].forEach(i => {
  const x = 0.4 + i * (cardW + 0.2);
  slide.addShape(pptx.shapes.RECTANGLE, {
    x, y: 2.0, w: cardW, h: 4.8,
    fill: { color: '2B3646' }, line: { color: '2B3646' }
  });
  slide.addShape(pptx.shapes.RECTANGLE, {
    x, y: 2.0, w: cardW, h: 0.06,
    fill: { color: CARD_ACCENT[i] }, line: { color: CARD_ACCENT[i] }
  });
});
```

---

### 6. Numbered List Rows
**Use:** steps, principles, best practices (3–7 items)

**Structure:**
- Background: `#2C3747`
- 3–7 horizontal cards (`#2B3646`)
- Left: cyan circle with number (Museo Sans 900, 13pt, white)
- Middle: bold title (Museo Sans 900, 13pt, white)
- Right: description text (Museo Sans 300, 11pt, white)
- Left edge of each card: cyan stripe (0.05" wide)

**Compute card height (never hardcode!):**
```
card_height = accent_bar(5pt) + padding_top(12pt) + lines × line_height + padding_bottom(10pt)
1 title + 1 body line:  5+12+13+11+10 = 51pt → 55pt
1 title + 2 body lines: 5+12+13+11+11+10 = 62pt → use 70pt
```

---

### 7. Phase Flow / Transformation Path
**Use:** multi-stage transformation, roadmap

**Structure:**
- 3 columns with cyan header blocks
- Phase header: "PHASE 1/2/3" ALL CAPS on `#07B1EB` background
- Bold phase title below (Museo Sans 900, white)
- Bullet points on `#2B3646` background
- Arrow separators between columns

---

### 8. Two-Column Comparison
**Use:** before vs. AI-native, challenge vs. approach

**Left column:** status quo (dark card, muted header)
**Right column:** SQUER approach (cyan header, emphasized text)

---

### 9. Team / People Grid
**Use:** team introduction

- Photo (round or rectangular) + name (Museo Sans 900, white) + role (Museo Sans 300, cyan)
- Background `#2C3747`

---

### 10. Client Reference / Case Study
- Section label: "CUSTOMERS / REFERENCES"
- Main case: client logo + CASE TITLE (CAPS, Museo Sans 900) + body text (Museo Sans 300, 11pt)

---

### 11. Quote / Testimonial
- Large opening quotation mark (cyan)
- Quote text: 16–20pt, Museo Sans 300, white, italic
- Attribution: small, cyan

---

## Recurring Design Elements

### Section Label
```js
slide.addText('SECTION LABEL', {
  x: 0.4, y: 0.3, w: 8, h: 0.25,
  fontSize: 10, bold: true, color: '07B1EB',
  charSpacing: 4, fontFace: 'Museo Sans 900'
});
```

### Slide Headline
```js
slide.addText('Slide Headline', {
  x: 0.4, y: 0.6, w: 12.5, h: 1.1,
  fontSize: 32, bold: true, color: 'FFFFFF',
  fontFace: 'Museo Sans 900'
});
```

### SQUER Wordmark (every slide)
```js
slide.addText('SQUER', {
  x: 11.9, y: 7.0, w: 1.2, h: 0.35,
  fontSize: 20, bold: true, color: 'FFFFFF',
  fontFace: 'Museo Sans 900', align: 'right', margin: 0
});
```

### Headline with Cyan Highlight
```js
slide.addText([
  { text: 'We support you from ', options: { color: 'FFFFFF' } },
  { text: 'development', options: { color: '07B1EB' } },
  { text: ' to ', options: { color: 'FFFFFF' } },
  { text: 'agility', options: { color: '07B1EB' } },
], {
  x: 0.4, y: 0.6, w: 12.5, h: 1.1,
  fontSize: 32, bold: true, fontFace: 'Museo Sans 900'
});
```

---

## Quick-Start Boilerplate (pptxgenjs)

```js
const pptx = new PptxGenJS();
pptx.layout = 'LAYOUT_WIDE'; // 13.33" × 7.5"

const C = {
  bg:      '2C3747',  // primary background (verified)
  card:    '2B3646',  // cards
  cardMid: '354358',  // third-level cards
  white:   'FFFFFF',
  cyan:    '07B1EB',  // primary accent (verified)
  coral:   'FF6A6A',  // warnings / risk
  amber:   'FFC000',  // highlights / time
  green:   '92D050',  // success
  muted:   '8899AA',  // footer / captions
};

function newSlide(pptx) {
  const s = pptx.addSlide();
  s.addShape(pptx.shapes.RECTANGLE, {
    x: 0, y: 0, w: '100%', h: '100%', fill: { color: C.bg }
  });
  s.addText('SQUER', {
    x: 11.9, y: 7.0, w: 1.2, h: 0.35,
    fontSize: 20, bold: true, color: C.white,
    fontFace: 'Museo Sans 900', align: 'right', margin: 0
  });
  return s;
}

function sectionLabel(s, text, x = 0.4, y = 0.3) {
  s.addText(text, {
    x, y, w: 8, h: 0.25,
    fontSize: 10, bold: true, color: C.cyan,
    charSpacing: 4, fontFace: 'Museo Sans 900'
  });
}

function headline(s, text, y = 0.6, size = 32) {
  s.addText(text, {
    x: 0.4, y, w: 12.5, h: 1.1,
    fontSize: size, bold: true, color: C.white,
    fontFace: 'Museo Sans 900'
  });
}

function body(s, text, y = 1.8) {
  s.addText(text, {
    x: 0.4, y, w: 12.5, h: 0.7,
    fontSize: 13, color: C.white, fontFace: 'Museo Sans 300'
  });
}

function card(s, x, y, w, h, title, bodyText, accentColor = C.cyan) {
  s.addShape(pptx.shapes.RECTANGLE, {
    x, y, w, h, fill: { color: C.card }, line: { color: C.card }
  });
  s.addShape(pptx.shapes.RECTANGLE, {
    x, y, w, h: 0.06, fill: { color: accentColor }, line: { color: accentColor }
  });
  s.addText(title, {
    x: x + 0.15, y: y + 0.12, w: w - 0.3, h: 0.45,
    fontSize: 13, bold: true, color: C.white, fontFace: 'Museo Sans 900'
  });
  if (bodyText) s.addText(bodyText, {
    x: x + 0.15, y: y + 0.65, w: w - 0.3, h: h - 0.8,
    fontSize: 11, color: C.white, fontFace: 'Museo Sans 300', valign: 'top'
  });
}

function footer(s, text) {
  s.addText(text, {
    x: 0.4, y: 7.2, w: 12.5, h: 0.22,
    fontSize: 8.5, color: C.muted, fontFace: 'Calibri'
  });
}

const FOOTER_VIENNA = 'SQUER Solutions GmbH  |  Althanstraße 4/3/63  |  1090 Vienna  |  Austria  |  office@squer.at';
const FOOTER_FULL   = 'SQUER Solutions Deutschland GmbH  |  August-Everding-Str. 25  |  81671 Munich  |  SQUER Solutions GmbH  |  Althanstraße 4/3/63  |  1090 Vienna  |  Austria  |  office@squer.io';
```

---

## Known Coordinates (LAYOUT_WIDE = 13.33" × 7.5")

```
Slide width:  13.33"  |  Slide height: 7.50"

Margins:      left x=0.4", right x=12.93"
Usable width: 12.53"

Section label: y=0.30", h=0.25"
Headline:      y=0.60", h=1.10"
Content start: y=1.80"
Footer:        y=7.20", h=0.22"
Wordmark:      x=11.90", y=7.00", w=1.20"

3-Card layout (3 equal-width cards, 0.2" gap):
  cardW = 4.04"   →  x[0]=0.40, x[1]=4.64, x[2]=8.88

Stats grid 2×3 (6 tiles):
  cardW=4.04", cardH=2.0"
  rows: y[0]=1.80, y[1]=4.00
  cols: x[0]=0.40, x[1]=4.64, x[2]=8.88
```

---

## Anti-Patterns

| ❌ Don't do this | ✅ Do this instead |
|---|---|
| Background `#222B38` (old wrong value) | `#2C3747` — verified from XML |
| Arial Black as headline font | **Museo Sans 900** |
| Calibri as headline font | Museo Sans 900 (Calibri only as footer fallback) |
| Single cyan variant `#00B0E8` | `#07B1EB` primary — `#1EAEE9` / `#00B0F0` also valid |
| White slide backgrounds as default | `#2C3747` |
| Decorative dividing lines under titles | Whitespace + section label |
| Centered body text | Left-aligned |
| Text-only slides without a visual element | Cards, stats, icons, shapes |
| Gradients as background | Solid dark |
| LAYOUT_16x9 (10" × 5.625") | LAYOUT_WIDE (13.33" × 7.5") |
| Reuse position values from LAYOUT_16x9 | Recompute coordinates for LAYOUT_WIDE |
| Hardcoded card heights without calculation | Dynamic: accent_bar + padding + lines × line_height |
