# Outland Maps — Public NAIP Ultra-HD (z17) Tile Builder

Open-source Python tile-packaging utility used by **Outland Maps LLC** (`https://outlandmaps.com`) to convert public-domain **USDA NAIP / USGS National Map** (`USGSNAIPPlus`) zoom-17 aerial imagery into verified `.pmtiles` archives.

- **Data Source:** Public-domain USDA NAIP / USGS National Map (`USGSNAIPPlus/ImageServer`).
- **Workflow Security:** Builds trigger strictly via manual owner `workflow_dispatch` (never on external pull requests). Storage credentials remain encrypted in GitHub Repository Secrets.
- **License:** MIT — Outland Maps LLC (`support@outlandmaps.com`).
