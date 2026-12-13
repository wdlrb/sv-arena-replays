# sv-arena-replays

Stateless GitHub Actions runner for temporarily buffering **1700+ Elo** SV AiRENA replays for downstream ingestion.

- **Nothing is committed or stored in this repository** (`permissions: contents: read`).
- Runs every 30 minutes (`7,37 * * * *`, polling every 90s for 28 min) plus manual 5.5-hour bursts.
- Deduplicates across runs using `actions/cache` (`seen_ids.txt`).
- Uploads each batch as a **3-day auto-expiring Actions artifact** (or pushes directly into a private target repository if `PRIVATE_REPO_TOKEN` secret is configured).
