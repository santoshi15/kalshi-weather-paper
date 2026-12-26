# Kalshi Paper ops branch (main)

Holds only the GitHub Actions stale-snapshot watchdog (`.github/workflows/stale-watchdog.yml`).
The dashboard itself is published from the `gh-pages` branch, which `pages-mirror/publish.py` force-pushes every ~2 minutes.
Do not move the workflow to `gh-pages`; it would be wiped.
