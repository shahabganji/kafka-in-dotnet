# Maturity Levels Slide — Recipe

This recipe explains how to produce a SQUER "Maturity Levels" slide for
any topic without redrawing the layout from scratch. The reference
template lives next to this file at `maturity-layer-examples.pptx`. A
ready-to-adapt Node.js script lives at `apply-maturity-slide.template.js`.

---

## 1. When to use this recipe

Reach for this layout whenever the deck needs to communicate a
**multi-tier progression** (2–5 levels) where the top tier is the most
mature / advanced state and the bottom tier is the entry state. Typical
uses: "AI Adoption Maturity", "Testing Maturity", "Cloud-Native
Maturity", "DataOps Maturity", "Platform Engineering Maturity".

A 2-tier pyramid works here too when the two states are a clear
apex-vs-entry pair (mature vs baseline, "target state" vs "current
state") rather than opposites. See §6 for the exact repositioning when
you reduce tiers.

For other shapes:

- **6 or more tiers** → use the *Numbered List Rows* layout. The pyramid
  visually does not scale beyond 5 stacked layers.
- **2 opposing concepts, not a progression** (e.g. "before vs after")
  → use the *Two-Column Comparison* layout instead; it reads as a
  comparison, not a ladder.
- **A flat list of items without ordering** → use *3-Card Layout* or
  *Numbered List Rows*.

---

## 2. Why a recipe and not just "open the template and edit"

The reference template (`maturity-layer-examples.pptx`) is a single-slide
deck that assumes its own slideMaster, its own `slideLayout12`, and
carries an off-screen decorative image. Dropping its `slide1.xml`
verbatim into another deck produces:

- A **white background** — the slide has no `<p:bg>`; it falls back to
  the slideMaster's `<a:schemeClr val="bg1"/>`, which in most decks
  resolves to white via the theme's `lt1 = #FFFFFF`.
- **Missing title and section label** — both are placeholder shapes that
  inherit position and styling from `slideLayout12.xml`. The target deck
  has a different layout, so the placeholders render at the wrong
  position or not at all.
- **A broken zip** — the slide's `<p:pic>` references an `image1.png`
  that the target deck doesn't carry, leaving a dangling relationship.
- **Mixed cyan variants** — the reference uses `#27AAE1` and
  `<a:schemeClr val="accent1"/>` (which resolves to `#1EAEE9`)
  inconsistently, violating "one cyan per deck" from the brand design
  system.

The recipe below fixes all four problems plus adds the per-level
semantic colours that distinguish SQUER multi-item slides.

---

## 3. Reference template anatomy

The reference slide has 11 visible shapes plus 2 placeholders and 1
off-screen picture. All measurements are in inches, EMU per inch is
914,400. Coordinates are origin-top-left.

### Pyramid (left half)

| Shape | Position (in) | Size (in) | Fill | Notes |
|---|---|---|---|---|
| Base | (0.96, 3.83) | 4.09 × 4.09 | `#3E4B60` | Slightly wider than the layers above; provides the "footprint" beneath the stack |
| Layer 1 (lowest) | (1.20, 4.07) | 3.43 × 3.43 | `#3E4B60` | Bottom-most stacked square |
| Layer 2 | (1.22, 3.31) | 3.43 × 3.43 | `#44536A` | |
| Layer 3 | (1.22, 2.65) | 3.43 × 3.43 | `#52647F` | |
| Layer 4 | (1.22, 1.97) | 3.43 × 3.43 | `#52647F` | Same fill as Layer 3 — depth comes from outerShdw and glow |
| Layer 5 (top) | (1.34, 1.27) | 3.43 × 3.43 | `#617697` | Lightest layer; sits in front of all others |

Each layer is drawn bottom-first so each upper (lighter) layer occludes
most of the layer beneath, exposing only a thin sliver. All layers carry
heavy `<a:outerShdw blurRad="855610" sx="102000" sy="102000"/>` for
depth. Layers 2–5 additionally carry `<a:glow rad="101600">` with
varying colours; the topmost layer's glow is cyan-tinted, which produces
the highlighted-apex effect.

### Cards (right half, top → bottom = most → least advanced)

| # | Position y (in) | Size (in) | Fill |
|---|---|---|---|
| 1 (apex) | 1.69 | 7.53 × 0.96 | `#2C3646` |
| 2 | 2.71 | 7.53 × 0.96 | `#2C3646` |
| 3 | 3.73 | 7.53 × 0.96 | `#2C3646` |
| 4 | 4.76 | 7.53 × 0.96 | `#2C3646` |
| 5 (entry) | 5.78 | 7.53 × 0.96 | `#2C3646` |

All 5 cards share `x = 5.43`. Each contains a bold cyan **title run**
followed by a Museo Sans 300 description run.

### Connectors

5 `curvedConnector3` connectors bridge each pyramid step to its
corresponding card — small visual hint of the mapping. Keep them as-is.

### Title + section label (placeholders inheriting from slideLayout12)

| Element | Position (in) | Size (in) | Style |
|---|---|---|---|
| Section label (`<p:ph type="body"/>`) | (0.60, 0.58) | 12.13 × 0.49 | 12pt Museo Sans 900, cyan, `spc="400"`, ALL CAPS |
| Title (`<p:ph type="title"/>`) | (0.60, 1.07) | 12.13 × 1.15 | 32pt Museo Sans 900, white |

### Off-screen decoration

A single `<p:pic>` lives at `x = 13.63in` (off the 13.33in canvas),
referencing `image1.png` via the slide's `_rels/slide1.xml.rels`. It is
purely decorative and **must be stripped** before transplanting the
slide.

---

## 4. The 9-step recipe

The template script implements all 9 steps; this section explains the
*why* so you can adapt confidently if the target topic needs a tweak.

1. **Load the reference slide XML as the canvas.** Open
   `references/maturity-layer-examples.pptx` with JSZip and read
   `ppt/slides/slide1.xml` as a string. Don't try to recreate the
   pyramid in `pptxgenjs` — the `outerShdw` (855,610 EMU blur), the
   per-layer `glow` colours, and the stepped-square overlap are not
   worth reproducing.
2. **Convert the title and section-label placeholders to explicit
   shapes.** Find the two `<p:sp>` blocks containing
   `<p:ph type="title"/>` and `<p:ph type="body"/>` and replace each
   with an explicit-position `<p:sp>` whose `<a:xfrm>` matches the
   `slideLayout12.xml` defaults (see table above). The slide is now
   self-contained — it renders correctly against any slideLayout because
   it stops asking the layout for placeholder positions.
3. **Strip the off-screen `<p:pic>`.** A single global regex replace of
   `<p:pic>…</p:pic>` removes the decoration. The corresponding `image`
   relationship in the slide's `_rels` becomes an orphan; the target
   deck's existing `slide<N>.xml.rels` (slideLayout + notesSlide rels
   only) stays untouched and PowerPoint ignores the missing reference.
4. **Substitute the AI-topic text with the target-topic text.** Walk a
   `[from, to]` array and `xml.split(from).join(to)`. Pairs needed:
   - `"AI-Augmented Maturity Level"` → your big title.
   - `"AI-Boosted Use Cases"` → your section label (will be uppercased
     anyway — but be safe).
   - One pair per card title: `"Multi-Agent"`, `"MCP Tool Connection"`,
     `"Skills, Commands, Hooks"`, `"Intent Prompting"`, `"Autocomplete"`.
   - One pair per card description.

   **Special case for card 3.** The reference template highlights
   `Claude.md` and `Agents.md` with separate styled runs, so the
   description text spans 4 sibling `<a:r>` runs:
   `Claude.md` / `, ` / `Agents.md` / `, Project context files, …`.
   Substitute them piecewise:

   ```js
   xml = xml.split(">Claude.md<").join(">YourFirstThing<");
   xml = xml.split(">Agents.md<").join("><");                  // strip
   xml = xml.split(", Project context files, Domain-Specific templates, Automated multi-stage processes, Reusable workflows")
            .join(", your second thing, third thing");
   xml = xml.split(">, </a:t>").join("></a:t>");              // collapse stray separator
   ```

5. **Normalize every cyan variant to one brand cyan.** The reference
   uses `#27AAE1` (Cyan Light), `#1EAEE9` (Cyan Theme), and
   `<a:schemeClr val="accent1"/>` (theme accent → `#1EAEE9`)
   interchangeably. Pick one cyan for the deck (default `#07B1EB`) and
   replace each variant:

   ```js
   for (const v of ["27AAE1", "1EAEE9", "00B0F0"]) {
     xml = xml.replace(new RegExp(`val="${v}"`, "gi"), `val="${BRAND.cyan}"`);
   }
   xml = xml.replace(/<a:schemeClr val="accent1"\s*\/>/g,
                     `<a:srgbClr val="${BRAND.cyan}"/>`);
   ```

6. **Colour each card title with a level-specific brand colour.** This
   matches the deck's convention on every other multi-item slide
   (acks, capabilities, …) — distinct items earn distinct palette
   colours that read semantically.

   | Level (top → bottom) | Colour | Brand role |
   |---|---|---|
   | 5 (apex)         | `#92D050` green  | mature / success |
   | 4                | `#07B1EB` cyan   | primary accent |
   | 3                | `#FFC000` amber  | highlight |
   | 2                | `#FF6A6A` coral  | attention / risk |
   | 1 (entry)        | `#8899AA` muted  | neutral / starting point |

   To find each title's run robustly, **use a regex with negative
   look-aheads** — the naive non-greedy form latches onto the first
   `<a:r>` in the document and rewrites the wrong fill:

   ```js
   const re = new RegExp(
     `<a:r>(?:(?!<\\/a:r>)[\\s\\S])*?<a:t>${escaped}</a:t>` +
     `(?:(?!<\\/a:r>)[\\s\\S])*?<\\/a:r>`,
     "g"
   );
   xml = xml.replace(re, run => run.replace(
     /(<a:solidFill>\s*<a:srgbClr val=")[A-F0-9]{6}("\s*\/>\s*<\/a:solidFill>)/,
     `$1${color}$2`
   ));
   ```

7. **Inject an explicit dark background rectangle.** Insert a full-slide
   shape — `(x=0, y=0)` to `(cx=12,192,000, cy=6,858,000)` EMU
   (= 13.33" × 7.5") — filled `#2C3747`, immediately after `</p:grpSpPr>`.
   This guarantees the slide reads dark even when the target deck's
   slideMaster `bg1` resolves to white.
8. **Inject the SQUER wordmark.** Brand consistency: every slide in a
   SQUER deck carries the wordmark bottom-right. Add an explicit text
   shape `(11.9, 7.0)`, `1.2 × 0.35`, 20pt Museo Sans 900 white,
   `algn="r"`, also right after `</p:grpSpPr>`.
9. **Write the modified slide back into the target deck.** Locate the
   slide to replace by a unique substring in its current text content
   (e.g. your draft title or the post-replacement title — include both
   so the script is idempotent across reruns), then overwrite that
   slide's XML with the produced string and re-save the zip.
10. **Move connectors to the end of the shape tree.** In OOXML, z-order
    is document order — later shapes render on top. The reference
    template's connectors sit between pyramid tiers, so the top-tier
    connector ends up *behind* the pyramid stack. After all other shape
    modifications, extract every `<p:cxnSp>` block and re-insert them
    just before `</p:spTree>`:

    ```js
    const cxnBlocks = [];
    xml = xml.replace(/<p:cxnSp>[\s\S]*?<\/p:cxnSp>/g, (m) => {
      cxnBlocks.push(m); return "";
    });
    xml = xml.replace("</p:spTree>", cxnBlocks.join("") + "</p:spTree>");
    ```

11. **Clean orphan media relationships from the slide's `_rels`.** Step 3
    strips `<p:pic>` but leaves a `<Relationship>` in the slide's
    `_rels/slideN.xml.rels` that points to `../media/image1.png`. If the
    target deck doesn't carry that file, PowerPoint shows "needs repair"
    on open. After writing the slide XML into the target zip, strip any
    media relationship from the corresponding rels file:

    ```js
    const relsPath = slideName.replace("slides/", "slides/_rels/") + ".rels";
    if (zip.files[relsPath]) {
      let rels = await zip.file(relsPath).async("string");
      rels = rels.replace(
        /<Relationship[^>]*Target="[^"]*\/media\/[^"]*"[^>]*\/>/g, ""
      );
      zip.file(relsPath, rels);
    }
    ```

---

## 5. Per-level colour mapping

All five colours are direct lifts from the brand palette in
`brand-design-system.md`. Use the same five whenever you build a
maturity slide so the colour-to-level meaning is consistent across
SQUER decks.

| Level | Colour | Hex | Meaning |
|---|---|---|---|
| 5 (apex)         | green  | `#92D050` | mature / success |
| 4                | cyan   | `#07B1EB` | primary accent |
| 3                | amber  | `#FFC000` | highlight |
| 2                | coral  | `#FF6A6A` | attention / risk |
| 1 (entry)        | muted  | `#8899AA` | neutral / starting point |

---

## 6. Adapting to N levels (2–5)

The reference template has exactly 5 tiers, but the layout scales to 2,
3, 4, or 5 tiers with a strict rule:

> **Bookends are fixed; remove from the middle.**
> The top (apex) and bottom (entry) tiers carry the narrative — most
> mature vs. starting point. When you reduce the count, drop middle
> tiers, never a bookend. When you add, insert in the middle.

Dropping the top loses the "advanced" anchor; dropping the bottom loses
the "foundation" anchor. Either makes the slide read as a flat stack
instead of a progression. This is why the old "drop the bottom card"
advice was wrong and has been removed.

### 6.1 Which reference layers to keep

Reference layers are indexed 0..4, top → bottom. For a target layer
count `N`, keep these indices:

| N | Kept indices | Dropped indices | Reference titles kept |
|---|---|---|---|
| 5 | [0, 1, 2, 3, 4] | —          | Multi-Agent, MCP, Skills, Intent, Autocomplete |
| 4 | [0, 1, 3, 4]    | [2]        | Multi-Agent, MCP, Intent, Autocomplete          |
| 3 | [0, 2, 4]       | [1, 3]     | Multi-Agent, Skills, Autocomplete               |
| 2 | [0, 4]          | [1, 2, 3]  | Multi-Agent, Autocomplete                       |

"Kept" means the card `<p:sp>`, the tier `<p:sp>`, AND the connector
`<p:cxnSp>` stay — all three are a single "layer" unit and must be
added or removed together. Each reference layer's shape IDs:

| Idx | Card id | Tier id | Connector id |
|---|---|---|---|
| 0 (apex)  | 60 | 54 | 89 |
| 1         | 15 | 3  | 16 |
| 2         | 59 | 53 | 86 |
| 3         | 58 | 52 | 79 |
| 4 (entry) | 55 | 51 | 63 |

When a layer is dropped, delete all three of its shape XML blocks from
the slide. A stray connector whose `stCxn`/`endCxn` points at a removed
shape is not merely cosmetic — it renders as an orphan dot+line and can
break PowerPoint's "Repair" on save.

### 6.2 Repositioning tables (EMU coordinates)

All measurements in English Metric Units. Slide content vertical centre
is `y = 3,900,000` (the space between title bottom ~1,400,000 and
wordmark top ~6,400,000). Tier `cx = cy = 3,138,568`; card
`cx = 6,883,626`, `cy = 876,375`; halo (`id=46`) `cx = cy = 3,738,555`.

#### Tier y positions

| N | Layer 0 (top) | 1 | 2 | 3 | 4 (bottom) | Tier Δ |
|---|---|---|---|---|---|---|
| 5 | 1,300,000 | 1,900,000 | 2,500,000 | 3,100,000 | 3,700,000 | 600,000 |
| 4 | 1,299,425 | 1,921,067 | 2,522,938 | 3,219,159 | —         | ≈ 620,000 |
| 3 | 1,299,425 | 2,259,292 | 3,219,159 | —         | —         | 959,867 |
| 2 | 2,008,904 | 2,628,904 | —         | —         | —         | 620,000 |

Tier `x`:
- Non-bottom tiers: `x = 1,063,255`
- Bottom tier (reference id=51 style): `x = 1,046,805`

For N=3 and N=4 the bookend tiers sit at the v5-derived "canonical"
positions (the ones the reference pyramid sits at after a single global
`y−500,273, x−52,790` shift — which is what renders nicely below the
title without colliding with the wordmark). The middle tier for N=3 is
the midpoint between the bookends.

For N=2 the compact layout pulls both tiers toward the centre so the
pyramid doesn't take up the entire vertical span with nothing between.

For N=5 everything is centred on `y = 3,900,000` with a tight Δ so the
bottom tier's base stays above the wordmark.

#### Card y positions

| N | Card 0 (top) | 1 | 2 | 3 | 4 (bottom) | Card Δ |
|---|---|---|---|---|---|---|
| 5 | 1,461,812 | 2,461,812 | 3,461,812 | 4,461,812 | 5,461,812 | 1,000,000 |
| 4 | 1,660,361 | 2,868,709 | 4,077,057 | 5,285,404 | —         | 1,208,348 |
| 3 | 1,660,361 | 3,472,883 | 5,285,404 | —         | —         | 1,812,521 |
| 2 | 2,600,000 | 4,300,000 | —         | —         | —         | 1,700,000 |

Card `x = 4,980,660` for all layers. Card `cy = 876,375` (unchanged).

Note that cards are spread wider vertically than tiers. This is the v5
pattern: the first card sits *above* the top tier's centre and the last
card sits *below* the bottom tier's centre, so connectors arc in both
directions — top cards wipe down to their tier, bottom cards wipe up.

#### Halo position (id=46)

`halo.x = 822,831`. `halo.y = bottom_tier.y − 213,098`:

| N | halo.y |
|---|---|
| 5 | 3,486,902 |
| 4 | 3,006,061 |
| 3 | 3,006,061 |
| 2 | 2,415,806 |

### 6.3 Connector geometry

> **Integer EMU required.** All coordinates in OOXML must be integers.
> `CARD_CY / 2` (876375 / 2 = 438187.5) produces a fractional midpoint
> that propagates into `off.y` and `ext.cy`. PowerPoint silently drops
> fractional values to 0, making connectors invisible or flat. Always
> wrap midpoint calculations with `Math.round()`.

Each connector (one per layer) has `stCxn id` pointing to its card and
`endCxn id` pointing to its tier. Given a kept layer's card and tier:

```
tier_right_x   = tier.x + tier.cx                    // 4,201,823 or 4,185,374
card_left_x    = card.x                              // 4,980,660
card_center_y  = card.y + card.cy/2                  // card.y + 438,188
tier_center_y  = tier.y + tier.cy/2                  // tier.y + 1,569,284

flipV          = card_center_y < tier_center_y ? 1 : 0   // card above tier → flipV=1
off.x          = tier_right_x
off.y          = min(card_center_y, tier_center_y)
ext.x          = card_left_x - tier_right_x
ext.y          = abs(card_center_y - tier_center_y)
```

The connector's `rot="10800000"` (180°) stays. `<p:animEffect>` is not
needed; the connector is a curved path whose geometry is fully defined
by `off` + `ext` + the `flipV`/`rot` pair.

For the bottom tier (x = 1,046,805): `tier_right_x = 4,185,374` and
`ext.x = 4,980,660 − 4,185,374 = 795,286`. All other tiers use
`tier_right_x = 4,201,823` and `ext.x = 778,837`.

### 6.4 Per-level colour mapping for N < 5

Use the SQUER palette in top → bottom order, dropping the *middle*
colour(s) to match the dropped layer(s):

| N | Colours (top → bottom) |
|---|---|
| 5 | green, cyan, amber, coral, muted |
| 4 | green, cyan, coral, muted (drop amber = middle) |
| 3 | green, amber, muted (drop cyan & coral) |
| 2 | green, muted (only bookends) |

Tier fills are a monotonic dark-blue gradient, lightest at the top. For
all Ns use the reference template's top-4 tier fills in the order
`#617697 → #52647F → #44536A → #3E4B60`, mapped to the kept indices.

### 6.5 6+ levels

Switch to the Numbered List Rows layout. The pyramid does not scale
beyond 5 — the slivers between layers shrink below the eye's
discrimination threshold and the cards run out of vertical space.

---

## 7. Common pitfalls

- **White slide background.** You forgot step 7. The reference slide
  has no `<p:bg>` and falls back to the slideMaster's white scheme
  colour. Always inject the `#2C3747` rectangle.
- **Missing SQUER wordmark.** The reference slide doesn't carry one;
  brand requires every slide to have it. Always inject (step 8).
- **Mixed cyan variants visible on the slide.** You skipped step 5.
  Card titles end up rendered in `#27AAE1` while the section label
  renders in `#07B1EB` — visibly different shades.
- **All card titles end up the same colour.** Your per-level regex
  (step 6) used naive non-greedy matching. Use the negative look-ahead
  form so the regex matches the *nearest* `<a:r>` wrapping each title.
- **Broken zip / "PowerPoint cannot open this file".** You left the
  `<p:pic>` in but didn't carry over the `image1.png` media file.
  Always strip `<p:pic>` (step 3) — never copy the image.
- **Recreating the pyramid in `pptxgenjs`.** Don't. The shadows, glow,
  and stepped overlap aren't worth the time. Use the reference XML.
- **Dropped a bookend when reducing the layer count.** Removing the top
  ("apex") or bottom ("entry") tier breaks the progression narrative.
  Always remove from the middle per §6.1.
- **Orphan connector after dropping a layer.** The three shapes in a
  layer (card, tier, connector) must be deleted together. A lone
  `<p:cxnSp>` pointing at a removed id renders as a floating dot and
  can break PowerPoint's "Repair" dialog on next save.
- **Connector goes the wrong way after repositioning.** The sign of
  `card_center_y − tier_center_y` determines `flipV`. When you move
  cards or tiers, recompute `flipV` — don't copy the reference value
  blindly.
- **Wipe preset produces a top-down fly-in.** The "wipe from bottom"
  you want is the **Rise Up** preset (§8), not the Wipe preset.
  Using `presetID="2"` even with `presetSubtype="4"` renders as a
  hybrid fly-in / top-down visual in PowerPoint.
- **All layers reveal on one click.** Each layer group needs its own
  outer `<p:par>` with `indefinite` delay under the `mainSeq`. A
  single wrapping `<p:par>` collapses the clicks (§8).
- **Advanced tier doesn't animate with the rest.** You used a
  pptxgenjs-style `if (id <= 3) continue` filter. On the rewritten
  maturity slide the Advanced tier is `id="3"`. Filter by shape *name*
  instead (§8).
- **Fractional EMU coordinates make connectors invisible.** `CARD_CY /
  2` produces 438187.5. PowerPoint silently drops fractional EMU values
  to 0, so `off.y` and `ext.cy` both become 0 and the connector
  renders as an invisible dot. Wrap all midpoint calculations with
  `Math.round()` — see §6.3.
- **Connector renders behind the pyramid tier.** OOXML z-order =
  document order. The reference template's connectors sit between tier
  shapes, so the top connector ends up behind the top tier. After all
  other shape modifications, move every `<p:cxnSp>` block to the end
  of `<p:spTree>` — see step 10.
- **"Needs repair" dialog on open.** Step 3 strips `<p:pic>` but
  leaves a `<Relationship>` in the slide's `_rels` that points to
  `../media/image1.png`. If the target deck doesn't carry that media
  file, PowerPoint flags a broken reference. Strip orphan media
  relationships from the slide's rels file — see step 11.

---

## 8. Animating the maturity slide (per-layer reveal)

The audience reads the pyramid best when each layer builds on a click,
bottom-up — foundation first, apex last. The entrance that matches the
SQUER visual is **Rise Up** (also labelled *Float In* in PowerPoint),
not the Wipe preset. Every shape in a single layer wipes up together;
the next click reveals the next layer.

### 8.1 The preset — Rise Up, not Wipe

Use this combination on every shape that animates:

```
presetID       = 22        (Rise Up / Float In entrance)
presetClass    = entr
presetSubtype  = 4         (from bottom)
<p:animEffect transition="in" filter="wipe(down)">
duration       = 500 ms    (good default)
```

`filter="wipe(down)"` is PowerPoint's internal direction hint that
pairs with `presetID=22 presetSubtype=4` to produce a visual the
audience perceives as *rising up from below*. Do not use
`presetID="2"` (the Wipe preset) — even with `presetSubtype="4"` it
renders as a top-down fly-in hybrid.

Per-shape timing block:

```xml
<p:par>
  <p:cTn id="..." presetID="22" presetClass="entr" presetSubtype="4"
         fill="hold" grpId="0" nodeType="${clickEffect|withEffect}">
    <p:stCondLst><p:cond delay="0"/></p:stCondLst>
    <p:childTnLst>
      <p:set>
        <p:cBhvr>
          <p:cTn id="..." dur="1" fill="hold">
            <p:stCondLst><p:cond delay="0"/></p:stCondLst>
          </p:cTn>
          <p:tgtEl><p:spTgt spid="${spid}"/></p:tgtEl>
          <p:attrNameLst><p:attrName>style.visibility</p:attrName></p:attrNameLst>
        </p:cBhvr>
        <p:to><p:strVal val="visible"/></p:to>
      </p:set>
      <p:animEffect transition="in" filter="wipe(down)">
        <p:cBhvr>
          <p:cTn id="..." dur="500"/>
          <p:tgtEl><p:spTgt spid="${spid}"/></p:tgtEl>
        </p:cBhvr>
      </p:animEffect>
    </p:childTnLst>
  </p:cTn>
</p:par>
```

### 8.2 Click structure — one `<p:par>` per layer

Each layer group must live in **its own outer `<p:par>` with indefinite
delay**. A single wrapping `<p:par>` around all groups collapses every
layer into one click:

```
seq (mainSeq, cTn id=2)
  childTnLst
    par                              ← click 1: bottom layer
      cTn fill="hold"
        stCondLst: delay="indefinite"
        childTnLst
          par
            cTn fill="hold" delay=0
              childTnLst
                par (clickEffect)  ← first shape in layer
                par (withEffect)   ← other shapes, delay=0
                par (withEffect)
                ...
    par                              ← click 2: next layer up
      cTn fill="hold"
        stCondLst: delay="indefinite"
        ...
    ...                              ← one par per layer
```

Inside each group:

- **First shape** uses `nodeType="clickEffect"` — it waits for the
  user's click.
- **Remaining shapes** use `nodeType="withEffect"` with `delay="0"`,
  so they animate simultaneously with the first.

### 8.3 Shape order per layer group

Each layer group contains **tier + card + connector** for that layer.
For the bottom-most group, also include the halo (`id=46`) — the
decorative foundation should appear with the first click.

```
Group 1 (click 1, bottom layer):   [halo, bottom_tier, bottom_card, bottom_connector]
Group 2 (click 2):                 [tier, card, connector]
...
Group N (click N, apex):           [top_tier, top_card, top_connector]
```

### 8.4 The bldLst

Every animated shape needs a `<p:bldP>` entry with `animBg="1"`:

```xml
<p:bldLst>
  <p:bldP spid="46" grpId="0" animBg="1"/>
  <p:bldP spid="51" grpId="0" animBg="1"/>
  <p:bldP spid="55" grpId="0" animBg="1"/>
  <p:bldP spid="63" grpId="0" animBg="1"/>
  ...
</p:bldLst>
```

Without `animBg="1"` PowerPoint animates only the text; the shape's
fill pops in instantly — making cards flash before their content rises.

### 8.5 Shape picker rules (different from other slides)

When you build the list of shape IDs to animate on the maturity slide,
use **name-based filtering**, not id-based:

- Scan both `<p:sp>` and `<p:cxnSp>` — connectors animate too.
- **Exclude** by `name` attribute: `Title`, `Section Label`,
  `Text 52`, `Background`, `SQUER Wordmark`, plus any shape whose
  text contains `SQUER Solutions GmbH` (the footer).
- **Do not apply** the `if (id <= 3) continue` filter that works on
  pptxgenjs-generated slides. On the rewritten maturity slide, the
  Advanced tier has `id="3"` and the filter would hide it from the
  animation.

Title / section label / "12" caption are part of the slide frame,
not content — they should appear immediately on slide entry.
