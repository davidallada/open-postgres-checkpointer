---
type: gotcha
title: "Excalidraw filmstrip editing: glyph advance, text height, and render check"
description: "Editing docs/diagrams/*.excalidraw: Cascadia ■ advances 0.5859375 em, not 0.6, so align runs at that step; set text height from lineHeight; check by dropping the file on the canvas."
tags: [excalidraw, diagrams]
generated: {by: okf-wiki/unknown, at: 2026-11-18T00:32:56Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-18T00:32:56Z, commit: 4ad4f3e250ea}
sources:
  - {id: s1, resource: docs/diagrams/README.md, title: visual legend and file index for the filmstrips}
  - {id: s2, resource: docs/diagrams/*.excalidraw, title: 19 filmstrip files validated by dropping each on the canvas}
  - {id: s3, resource: "measured in the Excalidraw app with canvas measureText, 2026-11-17", title: Cascadia advance and text clipping observed in the app}
---

# Excalidraw filmstrip editing: glyph advance, text height, and render check

## Symptom

Overlaid squares and outline boxes drift visibly along runs of 20+ packed ■ glyphs, and multi-line
text is clipped in the Excalidraw app[^s3].

## What fails

Aligning glyphs at the assumed 0.6 em advance. Taking a text height from the font's default line
height instead of the element's own `lineHeight`[^s3].

## What works

Place the i-th glyph at `x + i*0.5859375*fontSize`. Store text height as `lines*fontSize*lineHeight`
using the element's own `lineHeight`. Check each edited file by dropping it on the Excalidraw canvas
in headless Chrome: its element count must equal the non-deleted count in
`localStorage['excalidraw']`, with no page errors[^s2].

## Why

With `document.fonts.load('22px Cascadia')`, `measureText` gives every glyph, including ■, an advance
of 12.890625 px at size 22, which is 0.5859375 em (seen 2026-11-17)[^s3]. Cascadia lacks some glyphs
(⊉) and ligates `->>`, so render any new glyph before trusting it. The colour and shape language is
in the README legend; link it rather than copy it[^s1].

## Verify

- `docs/diagrams/README.md` :: `Legend`
