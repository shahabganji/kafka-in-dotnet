// SQUER Maturity-Levels Slide — Build Script Template
//
// This script rewrites a single slide in an existing .pptx with the
// SQUER pyramid+cards layout, copied from the reference template at
// references/maturity-layer-examples.pptx. The pyramid geometry,
// shadows, glow, and curved connectors are preserved verbatim from the
// reference; you only edit text content, per-level brand colours,
// and (optionally) the number of layers.
//
// Supports 2, 3, 4, or 5 tiers. Bookends (apex + entry) are fixed —
// when reducing the count, middle tiers are dropped, never a bookend.
// For 6+ tiers switch to the Numbered List Rows layout.
//
// Usage:
//   1. Copy this file into your deck-build pipeline.
//   2. Edit the "⇣ EDIT ⇣" blocks below for your topic.
//   3. Run:    node apply-maturity-slide.js
//   4. Open your deck in PowerPoint and verify the slide renders
//      correctly (dark bg, SQUER wordmark, pyramid with depth, cards
//      with distinct title colours, optional per-layer entrance
//      animation).
//
// Requires:   npm install jszip
//
// See `maturity-slide-recipe.md` (next to this file) for the full
// rationale of each transformation step, the N-layer repositioning
// tables (§6), and the animation spec (§8).

const fs    = require("fs");
const JSZip = require("jszip");

// =====================================================================
// ⇣ EDIT ⇣ — paths
// =====================================================================
//
// TARGET   : the .pptx you want to modify in place. The script overwrites
//            this file, so make a copy first if you need a backup.
// REF_PPTX : the SQUER reference template that lives next to this file
//            in the skill folder.
//
const TARGET   = "/path/to/your-deck.pptx";                                 // TODO
const REF_PPTX = "/path/to/skill/references/maturity-layer-examples.pptx";  // TODO

// =====================================================================
// ⇣ EDIT ⇣ — how to find the slide to replace
// =====================================================================
//
// Substring(s) that uniquely identify the slide in your deck. The first
// match wins. Include both the original-draft marker and the eventual
// replaced title so the script is idempotent across reruns.
//
const MATURITY_MARKERS = [
  "Maturity Checklist",         // TODO — your initial draft title / marker
  "Your Topic Maturity Levels", // TODO — the title this script will write
];

// =====================================================================
// ⇣ EDIT ⇣ — topic content + layer count
// =====================================================================
//
// TITLE         : the big white headline (rendered at y=1.07").
// SECTION_LABEL : the small cyan ALL-CAPS label above the title
//                 (y=0.58").
// LAYERS        : array of layer descriptors, ordered top→bottom
//                 (apex first, entry last). Length must be 2, 3, 4,
//                 or 5. Bookends (index 0 and the last index) are the
//                 apex and entry tiers — keep them meaningful.
//
const TITLE         = "Your Topic Maturity Levels";
const SECTION_LABEL = "SELF-ASSESSMENT";

const LAYERS = [
  // Default: 5 layers with the SQUER palette. Trim this array to 4, 3,
  // or 2 entries to reduce the pyramid (middles drop, bookends stay).
  { title: "Apex Tier Title",   body: "Description for the apex (most mature) tier",
    titleColor: "92D050" },  // green — mature / success
  { title: "Tier 4 Title",      body: "Description for tier 4",
    titleColor: "07B1EB" },  // cyan — primary accent
  { title: "Tier 3 Title",      body: "Description for tier 3",
    titleColor: "FFC000" },  // amber — highlight
  { title: "Tier 2 Title",      body: "Description for tier 2",
    titleColor: "FF6A6A" },  // coral — attention / risk
  { title: "Entry Tier Title",  body: "Description for the entry (starting) tier",
    titleColor: "8899AA" },  // muted — neutral
];

// =====================================================================
// ⇣ EDIT ⇣ — animation (optional)
// =====================================================================
//
// When true, each layer (tier + card + connector; plus halo on the
// bottom layer) reveals on its own click with a Rise Up entrance.
// See §8 of maturity-slide-recipe.md.
//
const ADD_ANIMATION = false;

// =====================================================================
// Below this line is structural code. You typically do not need to edit.
// =====================================================================

const EMU = 914400; // OOXML coordinate unit per inch.

const BRAND = {
  bg:    "2C3747",
  white: "FFFFFF",
  cyan:  "07B1EB",
};

// ---- Reference template layer map (top→bottom in the reference) ----
//
// Each entry is one "layer unit" (card + tier + connector). The
// refTitle and refBody are the exact strings to replace with the
// topic-specific content. The tierFill is the stepped-gradient colour
// to keep (matches the reference's monotonic blue stack).
//
const REF_LAYERS = [
  // 0 — apex
  { cardId: 60, tierId: 54, connId: 89,
    refTitle: "Multi-Agent",
    refBody:  "Multiple AI agents in Parallel, Autonomous task distribution, Orchestration",
    tierFill: "617697",
    bodyKind: "single" },
  // 1
  { cardId: 15, tierId: 3,  connId: 16,
    refTitle: "MCP Tool Connection",
    refBody:  "External tool integration, Real-time data access, Standardize protocol",
    tierFill: "52647F",
    bodyKind: "single" },
  // 2 — middle (multi-run body; see applyTextSubs)
  { cardId: 59, tierId: 53, connId: 86,
    refTitle: "Skills, Commands, Hooks",
    refBody:  null, // body rewritten via card-3 4-run collapse
    tierFill: "52647F",
    bodyKind: "multi" },
  // 3
  { cardId: 58, tierId: 52, connId: 79,
    refTitle: "Intent Prompting",
    refBody:  "Inline chat \u2013 Targeted instruction - IDE-integrated - Plan mode",
    tierFill: "44536A",
    bodyKind: "single" },
  // 4 — entry
  { cardId: 55, tierId: 51, connId: 63,
    refTitle: "Autocomplete",
    refBody:  "Tab Completion, Single-line suggestions, Context-Based Completion",
    tierFill: "3E4B60",
    bodyKind: "single" },
];

// Which reference indices to keep for target layer count N.
// Bookends (0 and 4) always stay; middles drop from the centre outwards.
// See recipe §6.1 for the rationale.
const KEEP_BY_N = {
  2: [0, 4],
  3: [0, 2, 4],
  4: [0, 1, 3, 4],
  5: [0, 1, 2, 3, 4],
};

// Pre-computed EMU positions per layer count. See recipe §6.2 for the
// tables and centring rationale.
const LAYOUTS = {
  5: {
    tiers:  [1300000, 1900000, 2500000, 3100000, 3700000],
    cards:  [1461812, 2461812, 3461812, 4461812, 5461812],
  },
  4: {
    tiers:  [1299425, 1921067, 2522938, 3219159],
    cards:  [1660361, 2868709, 4077057, 5285404],
  },
  3: {
    tiers:  [1299425, 2259292, 3219159],
    cards:  [1660361, 3472883, 5285404],
  },
  2: {
    tiers:  [2008904, 2628904],
    cards:  [2600000, 4300000],
  },
};

const TIER_CY       = 3138568;
const TIER_CX       = 3138568;
const TIER_X_MAIN   = 1063255;  // non-bottom tiers
const TIER_X_BASE   = 1046805;  // bottom tier
const CARD_X        = 4980660;
const CARD_CY       = 876375;
const CARD_CX       = 6883626;
const HALO_X        = 822831;
const HALO_CY       = 3738555;
const HALO_OFFSET   = 213098;   // halo.y = bottom_tier.y − offset

// =====================================================================
// Layout helpers
// =====================================================================

function validateLayers(layers) {
  const n = layers.length;
  if (!(n in KEEP_BY_N)) {
    console.error(`LAYERS must have 2, 3, 4, or 5 entries (got ${n}).`);
    console.error(`For 6+ tiers, switch to the Numbered List Rows layout.`);
    process.exit(1);
  }
  return n;
}

/** Compute all shape positions for a target layer count. */
function computeLayout(n) {
  const L = LAYOUTS[n];
  const keep = KEEP_BY_N[n];
  const bottomIdx = keep.length - 1;
  return {
    layerCount: n,
    // Kept reference layer indices, top→bottom.
    keptRefIdx: keep,
    // Tier positions (same order as keptRefIdx).
    tiers: keep.map((refIdx, i) => ({
      refIdx,
      x: refIdx === 4 ? TIER_X_BASE : TIER_X_MAIN,  // only reference idx 4 uses the base x
      y: L.tiers[i],
    })),
    // Card positions.
    cards: keep.map((refIdx, i) => ({
      refIdx,
      x: CARD_X,
      y: L.cards[i],
    })),
    // Halo (id=46) tracks the bottom tier.
    halo: { x: HALO_X, y: L.tiers[bottomIdx] - HALO_OFFSET },
  };
}

/** Connector geometry from a card and its tier. See recipe §6.3. */
function computeConnector(card, tier) {
  const tierRightX = tier.x + TIER_CX;
  const cardLeftX  = card.x;
  const cardMidY   = Math.round(card.y + CARD_CY / 2);
  const tierMidY   = Math.round(tier.y + TIER_CY / 2);
  const flipV      = cardMidY < tierMidY ? 1 : 0;
  return {
    off:   { x: tierRightX, y: Math.min(cardMidY, tierMidY) },
    ext:   { cx: cardLeftX - tierRightX, cy: Math.abs(cardMidY - tierMidY) },
    flipV,
  };
}

// =====================================================================
// XML builders
// =====================================================================

function replaceShape(xml, test, build) {
  const re = /<p:sp>[\s\S]*?<\/p:sp>/g;
  let m;
  while ((m = re.exec(xml)) !== null) {
    if (test(m[0])) {
      return xml.slice(0, m.index) + build() + xml.slice(m.index + m[0].length);
    }
  }
  return xml;
}

function buildTextShape({ id, name, x, y, w, h, text, sizeHp, bold, color, font, spacing, align }) {
  const spc = spacing ? ` spc="${spacing}"` : "";
  const pPr = align ? `<a:pPr algn="${align}"/>` : "";
  return `<p:sp>
<p:nvSpPr><p:cNvPr id="${id}" name="${name}"/><p:cNvSpPr/><p:nvPr/></p:nvSpPr>
<p:spPr>
<a:xfrm><a:off x="${Math.round(x * EMU)}" y="${Math.round(y * EMU)}"/><a:ext cx="${Math.round(w * EMU)}" cy="${Math.round(h * EMU)}"/></a:xfrm>
<a:prstGeom prst="rect"><a:avLst/></a:prstGeom>
<a:noFill/>
</p:spPr>
<p:txBody>
<a:bodyPr wrap="square" rtlCol="0" anchor="t"/>
<a:lstStyle/>
<a:p>${pPr}<a:r><a:rPr lang="en-US" sz="${sizeHp}" b="${bold ? 1 : 0}"${spc}><a:solidFill><a:srgbClr val="${color}"/></a:solidFill><a:latin typeface="${font}" panose="02000000000000000000" pitchFamily="2" charset="77"/></a:rPr><a:t>${text}</a:t></a:r></a:p>
</p:txBody>
</p:sp>`;
}

/** Full-slide background rectangle (LAYOUT_WIDE = 13.33" × 7.5"). */
function buildBackgroundRect() {
  return `<p:sp>
<p:nvSpPr><p:cNvPr id="9100" name="Background"/><p:cNvSpPr/><p:nvPr/></p:nvSpPr>
<p:spPr>
<a:xfrm><a:off x="0" y="0"/><a:ext cx="12192000" cy="6858000"/></a:xfrm>
<a:prstGeom prst="rect"><a:avLst/></a:prstGeom>
<a:solidFill><a:srgbClr val="${BRAND.bg}"/></a:solidFill>
<a:ln><a:solidFill><a:srgbClr val="${BRAND.bg}"/></a:solidFill></a:ln>
</p:spPr>
<p:txBody><a:bodyPr wrap="square" rtlCol="0"/><a:lstStyle/><a:p><a:endParaRPr lang="en-US"/></a:p></p:txBody>
</p:sp>`;
}

/** SQUER wordmark bottom-right. */
function buildSquerWordmark() {
  return buildTextShape({
    id: 9101, name: "SQUER Wordmark",
    x: 11.9, y: 7.0, w: 1.2, h: 0.35,
    text: "SQUER",
    sizeHp: 2000, bold: true, color: BRAND.white, font: "Museo Sans 900",
    align: "r",
  });
}

// =====================================================================
// Layer removal (for N < 5)
// =====================================================================

/** Remove the <p:sp> whose cNvPr id matches. */
function removeSpById(xml, id) {
  const re = new RegExp(
    `<p:sp>(?:(?!<\\/p:sp>)[\\s\\S])*?<p:cNvPr id="${id}"[^>]*(?:(?!<\\/p:sp>)[\\s\\S])*?<\\/p:sp>`
  );
  return xml.replace(re, "");
}

/** Remove the <p:cxnSp> whose cNvPr id matches. */
function removeCxnById(xml, id) {
  const re = new RegExp(
    `<p:cxnSp>(?:(?!<\\/p:cxnSp>)[\\s\\S])*?<p:cNvPr id="${id}"[^>]*(?:(?!<\\/p:cxnSp>)[\\s\\S])*?<\\/p:cxnSp>`
  );
  return xml.replace(re, "");
}

/** Drop all layers not in the keep set — card, tier, and connector together. */
function dropUnkeptLayers(xml, keptRefIdx) {
  const keptSet = new Set(keptRefIdx);
  REF_LAYERS.forEach((layer, idx) => {
    if (keptSet.has(idx)) return;
    xml = removeSpById(xml, layer.cardId);
    xml = removeSpById(xml, layer.tierId);
    xml = removeCxnById(xml, layer.connId);
  });
  return xml;
}

// =====================================================================
// Shape repositioning + connector rewrite
// =====================================================================

function setSpOff(xml, shapeId, newX, newY) {
  const re = new RegExp(
    `(<p:sp>(?:(?!<\\/p:sp>)[\\s\\S])*?<p:cNvPr id="${shapeId}"[^>]*(?:(?!<\\/p:sp>)[\\s\\S])*?<a:off x=")\\d+(" y=")\\d+("(?:(?!<\\/p:sp>)[\\s\\S])*?<\\/p:sp>)`
  );
  return xml.replace(re, `$1${newX}$2${newY}$3`);
}

function setCxnGeometry(xml, cxnId, flipV, offX, offY, extCx, extCy) {
  const re = new RegExp(
    `<p:cxnSp>((?:(?!<\\/p:cxnSp>)[\\s\\S])*?<p:cNvPr id="${cxnId}"(?:(?!<\\/p:cxnSp>)[\\s\\S])*?)<\\/p:cxnSp>`
  );
  return xml.replace(re, (_, inner) => {
    const xfrmReplacement = flipV
      ? '<a:xfrm rot="10800000" flipV="1">'
      : '<a:xfrm rot="10800000">';
    inner = inner.replace(/<a:xfrm[^>]*>/, xfrmReplacement);
    inner = inner.replace(/<a:off x="\d+" y="\d+"\/>/,
                          `<a:off x="${offX}" y="${offY}"/>`);
    inner = inner.replace(/<a:ext cx="\d+" cy="\d+"\/>/,
                          `<a:ext cx="${extCx}" cy="${extCy}"/>`);
    return "<p:cxnSp>" + inner + "</p:cxnSp>";
  });
}

/** Move all kept tiers, cards, connectors, and the halo to their computed positions. */
function repositionShapes(xml, layout) {
  for (let i = 0; i < layout.tiers.length; i++) {
    const refIdx    = layout.keptRefIdx[i];
    const { cardId, tierId, connId } = REF_LAYERS[refIdx];
    const tier      = layout.tiers[i];
    const card      = layout.cards[i];
    const conn      = computeConnector(card, tier);
    xml = setSpOff(xml, tierId, tier.x, tier.y);
    xml = setSpOff(xml, cardId, card.x, card.y);
    xml = setCxnGeometry(xml, connId, Boolean(conn.flipV),
                         conn.off.x, conn.off.y, conn.ext.cx, conn.ext.cy);
  }
  xml = setSpOff(xml, 46, layout.halo.x, layout.halo.y);
  return xml;
}

// =====================================================================
// Text substitution
// =====================================================================

function applyTextSubs(xml, layers, layout) {
  // Title + section label first.
  xml = xml.split("AI-Augmented Maturity Level").join(TITLE);
  xml = xml.split("AI-Boosted Use Cases").join(SECTION_LABEL);

  // Map each kept reference layer to a user-supplied layer.
  const keptRefIdx = layout.keptRefIdx;
  for (let i = 0; i < keptRefIdx.length; i++) {
    const ref = REF_LAYERS[keptRefIdx[i]];
    const dst = layers[i];
    xml = xml.split(ref.refTitle).join(dst.title);
    if (ref.bodyKind === "single") {
      xml = xml.split(ref.refBody).join(dst.body);
    }
    // bodyKind === "multi" handled below (card 3 / refIdx=2 special case).
  }

  // Card 3 (reference index 2) has its body split across 4 styled runs
  // (`Claude.md` / `, ` / `Agents.md` / `, Project context files, ...`).
  // Collapse into the user-supplied body, but only if that layer is kept.
  const card3Kept = keptRefIdx.indexOf(2);
  if (card3Kept !== -1) {
    const bodyText = layers[card3Kept].body;
    xml = xml.split(">Claude.md<").join(`>${bodyText}<`);
    xml = xml.split(">Agents.md<").join("><");
    xml = xml.split(", Project context files, Domain-Specific templates, Automated multi-stage processes, Reusable workflows").join("");
    xml = xml.split(">, </a:t>").join("></a:t>");
  }

  return xml;
}

function normalizeCyan(xml) {
  for (const v of ["27AAE1", "1EAEE9", "00B0F0"]) {
    xml = xml.replace(new RegExp(`val="${v}"`, "gi"), `val="${BRAND.cyan}"`);
  }
  xml = xml.replace(/<a:schemeClr val="accent1"\s*\/>/g,
                    `<a:srgbClr val="${BRAND.cyan}"/>`);
  return xml;
}

/**
 * Apply each layer's titleColor to its card's title run. Robust regex
 * uses negative look-aheads so it matches the *nearest* <a:r> wrapping
 * the title text — see recipe §6 and §7 for the reasoning.
 */
function applyPerLevelTitleColors(xml, layers) {
  for (const layer of layers) {
    const escaped = layer.title.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const re = new RegExp(
      `<a:r>(?:(?!<\\/a:r>)[\\s\\S])*?<a:t>${escaped}<\\/a:t>` +
      `(?:(?!<\\/a:r>)[\\s\\S])*?<\\/a:r>`,
      "g"
    );
    xml = xml.replace(re, (run) =>
      run.replace(
        /(<a:solidFill>\s*<a:srgbClr val=")[A-F0-9]{6}("\s*\/>\s*<\/a:solidFill>)/,
        `$1${layer.titleColor}$2`
      )
    );
  }
  return xml;
}

// =====================================================================
// Animation timing (optional) — Rise Up per layer group
// =====================================================================
//
// See recipe §8 for the structure. Each layer group is its own outer
// <p:par> with indefinite delay, under the mainSeq. Within a group,
// the first shape uses clickEffect; the rest use withEffect.

function riseUpAnim({ spid, nodeType, nextId }) {
  const a = nextId(), b = nextId(), c = nextId();
  return `<p:par><p:cTn id="${a}" presetID="22" presetClass="entr" presetSubtype="4" fill="hold" grpId="0" nodeType="${nodeType}"><p:stCondLst><p:cond delay="0"/></p:stCondLst><p:childTnLst><p:set><p:cBhvr><p:cTn id="${b}" dur="1" fill="hold"><p:stCondLst><p:cond delay="0"/></p:stCondLst></p:cTn><p:tgtEl><p:spTgt spid="${spid}"/></p:tgtEl><p:attrNameLst><p:attrName>style.visibility</p:attrName></p:attrNameLst></p:cBhvr><p:to><p:strVal val="visible"/></p:to></p:set><p:animEffect transition="in" filter="wipe(down)"><p:cBhvr><p:cTn id="${c}" dur="500"/><p:tgtEl><p:spTgt spid="${spid}"/></p:tgtEl></p:cBhvr></p:animEffect></p:childTnLst></p:cTn></p:par>`;
}

function buildMaturityTimingXml(layout) {
  // Ordering: bottom → top (entry tier first, apex last).
  // Each group contains the layer's [tier, card, connector]; the
  // bottom-most group additionally includes the halo (id=46) as its
  // first shape so the foundation decoration appears with click 1.
  const groups = [];
  for (let i = layout.tiers.length - 1; i >= 0; i--) {
    const refIdx = layout.keptRefIdx[i];
    const { cardId, tierId, connId } = REF_LAYERS[refIdx];
    const isBottom = i === layout.tiers.length - 1;
    const shapes = [];
    if (isBottom) shapes.push(46);  // halo
    shapes.push(tierId, cardId, connId);
    groups.push(shapes);
  }

  let id = 3;
  const nextId = () => id++;
  const groupParas = groups.map((shapes) => {
    const groupId = nextId();
    const innerId = nextId();
    const shapeAnims = shapes.map((spid, i) => riseUpAnim({
      spid,
      nodeType: i === 0 ? "clickEffect" : "withEffect",
      nextId,
    })).join("");
    return `<p:par><p:cTn id="${groupId}" fill="hold"><p:stCondLst><p:cond delay="indefinite"/></p:stCondLst><p:childTnLst><p:par><p:cTn id="${innerId}" fill="hold"><p:stCondLst><p:cond delay="0"/></p:stCondLst><p:childTnLst>${shapeAnims}</p:childTnLst></p:cTn></p:par></p:childTnLst></p:cTn></p:par>`;
  }).join("");

  const allShapes = groups.flat();
  const bldLst = allShapes.map((s) => `<p:bldP spid="${s}" grpId="0" animBg="1"/>`).join("");

  return `<p:timing><p:tnLst><p:par><p:cTn id="1" dur="indefinite" restart="never" nodeType="tmRoot"><p:childTnLst><p:seq concurrent="1" nextAc="seek"><p:cTn id="2" dur="indefinite" nodeType="mainSeq"><p:childTnLst>${groupParas}</p:childTnLst></p:cTn><p:prevCondLst><p:cond evt="onPrev" delay="0"><p:tgtEl><p:sldTgt/></p:tgtEl></p:cond></p:prevCondLst><p:nextCondLst><p:cond evt="onNext" delay="0"><p:tgtEl><p:sldTgt/></p:tgtEl></p:cond></p:nextCondLst></p:seq></p:childTnLst></p:cTn></p:par></p:tnLst><p:bldLst>${bldLst}</p:bldLst></p:timing>`;
}

// =====================================================================
// Main slide build
// =====================================================================

async function buildMaturitySlide() {
  const n      = validateLayers(LAYERS);
  const layout = computeLayout(n);

  const refZip = await JSZip.loadAsync(fs.readFileSync(REF_PPTX));
  let xml = await refZip.file("ppt/slides/slide1.xml").async("string");

  // 1) Title + section-label placeholders → explicit shapes.
  xml = replaceShape(xml,
    (b) => /<p:ph\s+type="title"/.test(b),
    () => buildTextShape({
      id: 9001, name: "Title",
      x: 0.60, y: 1.07, w: 12.13, h: 1.15,
      text: TITLE,
      sizeHp: 3200, bold: true, color: BRAND.white, font: "Museo Sans 900",
    })
  );
  xml = replaceShape(xml,
    (b) => /<p:ph\s+type="body"/.test(b),
    () => buildTextShape({
      id: 9002, name: "Section Label",
      x: 0.60, y: 0.58, w: 12.13, h: 0.49,
      text: SECTION_LABEL,
      sizeHp: 1200, bold: true, color: BRAND.cyan, font: "Museo Sans 900",
      spacing: 400,
    })
  );

  // 2) Drop off-screen <p:pic>.
  xml = xml.replace(/<p:pic>[\s\S]*?<\/p:pic>/g, "");

  // 3) Drop layers not in the keep set (for N < 5).
  xml = dropUnkeptLayers(xml, layout.keptRefIdx);

  // 4) Reposition kept shapes + recompute connector geometry.
  xml = repositionShapes(xml, layout);

  // 5) Substitute topic text.
  xml = applyTextSubs(xml, LAYERS, layout);

  // 6) Normalize every cyan variant to one brand cyan.
  xml = normalizeCyan(xml);

  // 7) Per-level semantic colours on card titles.
  xml = applyPerLevelTitleColors(xml, LAYERS);

  // 8+9) Inject dark background + SQUER wordmark as the first shapes.
  xml = xml.replace(
    /<\/p:grpSpPr>/,
    `</p:grpSpPr>${buildBackgroundRect()}${buildSquerWordmark()}`
  );

  // 9.5) Move connectors to end of shape tree so they render on top of
  //      pyramid tiers (z-order = document order in OOXML).
  {
    const cxnBlocks = [];
    xml = xml.replace(/<p:cxnSp>[\s\S]*?<\/p:cxnSp>/g, (m) => { cxnBlocks.push(m); return ""; });
    xml = xml.replace("</p:spTree>", cxnBlocks.join("") + "</p:spTree>");
  }

  // 10) Optional: Rise Up per-layer entrance animation.
  if (ADD_ANIMATION) {
    // Strip any existing <p:timing> from the reference slide first.
    xml = xml.replace(/<p:timing>[\s\S]*?<\/p:timing>/, "");
    const timing = buildMaturityTimingXml(layout);
    xml = xml.replace("</p:sld>", timing + "</p:sld>");
  }

  return xml;
}

// =====================================================================
// Main
// =====================================================================

async function main() {
  if (!fs.existsSync(TARGET)) {
    console.error(`Target not found: ${TARGET}. Edit the TARGET path.`);
    process.exit(1);
  }
  if (!fs.existsSync(REF_PPTX)) {
    console.error(`Reference template not found: ${REF_PPTX}. Edit the REF_PPTX path.`);
    process.exit(1);
  }

  const zip = await JSZip.loadAsync(fs.readFileSync(TARGET));
  const slideNames = Object.keys(zip.files)
    .filter((f) => /^ppt\/slides\/slide\d+\.xml$/.test(f))
    .sort();

  let replacedAt = null;
  for (const name of slideNames) {
    const xml = await zip.file(name).async("string");
    if (MATURITY_MARKERS.some((m) => xml.includes(m))) {
      const newXml = await buildMaturitySlide();
      zip.file(name, newXml);

      // Clean orphan media relationships from the slide's _rels file.
      // The reference template's <p:pic> (stripped in buildMaturitySlide)
      // leaves a dangling rId → ../media/image1.png. If not removed,
      // PowerPoint shows a "needs repair" dialog on open.
      const relsPath = name.replace("slides/", "slides/_rels/") + ".rels";
      if (zip.files[relsPath]) {
        let rels = await zip.file(relsPath).async("string");
        rels = rels.replace(/<Relationship[^>]*Target="[^"]*\/media\/[^"]*"[^>]*\/>/g, "");
        zip.file(relsPath, rels);
      }

      replacedAt = name;
      break;
    }
  }
  if (!replacedAt) {
    console.error("Could not locate the maturity slide. Update MATURITY_MARKERS.");
    process.exit(1);
  }

  const out = await zip.generateAsync({
    type: "nodebuffer",
    compression: "DEFLATE",
    compressionOptions: { level: 6 },
  });
  fs.writeFileSync(TARGET, out);
  console.log(`Replaced maturity slide at ${replacedAt} (${LAYERS.length} layers${ADD_ANIMATION ? ", animated" : ""})`);
  console.log(`Updated: ${TARGET}`);
}

main().catch((err) => { console.error(err); process.exit(1); });
