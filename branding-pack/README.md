# Bucklite — Brand Pack (SQLite Cobalt & Sky)

**Concept:** *Quill Vessel* — a flared bucket silhouette with the rising SQLite feather plume carved in negative space, rendered in refined Cobalt and Sky.

All SVG files are pure flat vector paths (zero live `<text>`, zero gradients, zero embedded rasters). The `bucklite` wordmark is outlined from **Inter Bold** (SIL Open Font License 1.1) with custom tight tracking and optical kerning.

## 1. Directory Guide

| Folder | Contents | When to use |
|---|---|---|
| `symbol/svg/` & `symbol/png/` | Standalone mark (`256`, `512`, `1024` px PNG) | Icons, README badges, slide decks, watermarks |
| `lockup/svg/` & `lockup/png/` | Symbol + `bucklite` wordmark (`767×256` ratio; `600`, `1200`, `2400` px wide PNG) | Docs headers, website nav, GitHub README banner |
| `wordmark/svg/` & `wordmark/png/` | Standalone `bucklite` wordmark (`497×146` ratio; `1200` px wide PNG) | Tight spaces where the symbol already appears nearby |
| `favicon-pack/` | `favicon.svg` (auto light/dark), `favicon-light.svg`, `favicon-dark.svg`, `favicon.ico` (16/32/48), `favicon-16/32/48.png`, `apple-touch-icon.png` (180), `icon-192.png`, `icon-512.png`, `maskable-512.png`, `site.webmanifest`, `head-snippet.html` | Browser tabs, bookmarks, iOS home screen, Android/PWA install |
| `app-icon/svg/` & `app-icon/png/` | Rounded-square app icons (`512`, `1024` px) & circle-safe avatars (`512` px) | GitHub org avatar, social profiles, desktop/CLI app icons |
| `social/` | `bucklite-social-preview-dark.png` & `bucklite-social-preview-light.png` (`1280×640` px) | GitHub repository Social Preview & Open Graph cards |
| `preview/` | `brand-sheet.html` / `brand-sheet.png` & `presentation.html` | Quick visual overview & mockups |

## 2. Which Variant Goes Where

| Surface / Background | Symbol / Lockup |
|---|---|
| White / light docs & UI | `*-color.*` (`#0F4C81` bucket, `#2EA8E6` plume, `#0F172A` wordmark) |
| GitHub Dark (`#0D1117`) / dark UI | `*-color-dark.*` (`#3B82F6` bucket, `#7DD3FC` plume, `#F8FAFC` wordmark) |
| Dark Cobalt tile (`#0F4C81`) | `bucklite-symbol-color-tile.*` (`#FFFFFF` bucket, `#7DD3FC` plume) |
| Single-colour brand print / UI | `*-mono-cobalt.*` (`#0F4C81`) |
| Single-colour light print / fax | `*-black.*` (`#000000`) |
| Single-colour dark / photo / sticker | `*-white.*` (`#FFFFFF`) |

## 3. Clear Space & Minimum Size

- **Clear space:** Keep at least **1 × rim height** (~24 units on the 256-unit artboard, or ~10% of the symbol height) clear on all sides around the symbol or lockup.
- **Minimum size:**

| Version | Screen | Print |
|---|---|---|
| Horizontal lockup | 104 px wide | 26 mm wide |
| Symbol | 16 px (use `favicon-pack/`) | 6 mm |

## 4. Colour Palette

| Role | Name | HEX | RGB | CMYK (approx) | Pantone (approx) |
|---|---|---|---|---|---|
| Primary / Tile | SQLite Cobalt | `#0F4C81` | `15, 76, 129` | `88, 41, 0, 49` | `7691 C` |
| Accent (Plume) | Sky Cyan | `#2EA8E6` | `46, 168, 230` | `80, 27, 0, 10` | `298 C` |
| Dark UI Bucket | Bright Cobalt | `#3B82F6` | `59, 130, 246` | — (digital) | — |
| Dark UI Plume / Tile | Ice Sky | `#7DD3FC` | `125, 211, 252` | — (digital) | — |
| Alt App-Icon Tile | Vibrant Sky | `#0284C7` | `2, 132, 199` | — (digital) | — |
| Light Wordmark | Deep Slate Ink | `#0F172A` | `15, 23, 42` | `64, 45, 0, 84` | — |
| Dark Wordmark | Crisp Ice | `#F8FAFC` | `248, 250, 252` | — (digital) | — |
| One-colour Black | Pure Black | `#000000` | `0, 0, 0` | `0, 0, 0, 100` | — |
| Reversed White | Pure White | `#FFFFFF` | `255, 255, 255` | `0, 0, 0, 0` | — |

## 5. Favicon Quick Install

Copy the contents of `favicon-pack/` to your site root and paste `favicon-pack/head-snippet.html` into `<head>`:

```html
<link rel="icon" href="/favicon.ico" sizes="48x48">
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="apple-touch-icon" href="/apple-touch-icon.png">
<link rel="manifest" href="/site.webmanifest">
<meta name="theme-color" content="#0F4C81">
```

`favicon.svg` automatically adapts to browser light/dark themes via `@media (prefers-color-scheme: dark)`.

### GitHub Repository Social Preview

GitHub does not provide a separate repository avatar or an API to upload a repository Social Preview image. To set it on GitHub, open **Settings → General → Social preview → Edit → Upload an image** and upload `social/bucklite-social-preview-dark.png` (or `social/bucklite-social-preview-light.png`).

## 6. Typography

- **Logo wordmark:** Outlined vector paths derived from **Inter Bold** (SIL OFL 1.1). Do not recreate the lockup by typing the name in a font.
- **Recommended brand stack:** `Inter` for UI/headings, `JetBrains Mono` or `ui-monospace` for CLI/code, system sans fallback (`-apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif`).

## 7. Do's & Don'ts

- Do use `*-color-dark.*` or `*-white.*` on dark surfaces (`#0D1117`, `#000000`, `#0F4C81`).
- Do use the vector SVGs on the web and high-res PNGs only where SVG is unsupported.
- Don't stretch, squash, rotate, or rearrange the symbol and wordmark inside a lockup.
- Don't add drop shadows, outlines, bevels, or gradients to the mark.
- Don't place the light-mode `#0F4C81` mark directly on a dark background without switching to `*-color-dark.*` or `*-white.*`.

## 8. Notes

- This pack covers digital vector/raster assets. For commercial trademark registration, run a formal trademark and reverse-image search before launch.
