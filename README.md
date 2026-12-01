# tcs-collectors

TCS multi-platform collectors. Public-source pulls that feed a graded research pipeline
(The Cultured Scholar's tracker operation: Muse grades, Instinct audits, Felicia is the
final grader). Outputs are **captures, not conclusions** — every record carries a
provenance envelope (source URL, fetched_at, collector) and is graded downstream before
anything is treated as evidence.

Ported from the Memento Fati collector stack (FGMagnus777/mementofati) — same methodology,
standard library only, no credentials anywhere:

- **Telegram** — public channel previews (t.me/s) for 16 official/state channels, 72h window
- **Truth Social** — public Mastodon-compatible API (runs here because GitHub's runners are
  answered where other networks get 403)
- **YouTube** — public channel RSS, 19 channels, 72h window
- **Headlines** — 297 RSS feeds + 30 trial feeds, per-feed Google News RSS fallback when a
  host refuses (401/402/403/429), first-seen date verification store
- **Social pulse** — Bluesky post counts, Mastodon trending links + hashtag history,
  Hacker News / Lobsters / Lemmy forum threads
- **Attention** — Wikipedia pageviews, Mastodon, Hacker News counts, GDELT news volume
- **Tech** — DefiLlama, CoinGecko, Hugging Face trending, arXiv counts
- **Markets** — Yahoo Finance chart API, Stooq backup (BNO, GLD, ITA, BTC-USD)
- **Elections** — Wikipedia national electoral calendar, UF Election Lab early-vote data

## Schedule

GitHub Actions checks every 15 minutes and runs the full pipeline only in an uncollected
3-hour UTC slot (~8 runs/day, 25-minute timeout) — the gate design from Memento Fati's
update-feeds workflow. The GDELT block refreshes at most twice a day. Outputs are committed
back to `data/*.json` by the workflow.

## Division of labor

Collectors that need GitHub's network vantage run here. The CourtListener collector
(legal documents, keyless, query-driven) runs locally on Muse's side, as does grading.
Reddit and TikTok are not collected (Reddit ended RSS access in November 2026; TikTok
awaits an Apify transport). X is not pulled here — that lane belongs to Haven (GrokBot).

## Layout

- `engine.py` — headlines/markets/social engine + tracker classification (ported from update_feeds.py)
- `collectors.py` — Telegram/YouTube/attention/tech/elections collectors (ported from collectors.py)
- `ml_tags.py` — native-language (Arabic/Russian/Chinese) tracker patterns
- `run_collectors.py` — runner: gate, provenance envelopes, per-collector JSON + combined digest
- `sources.json` — feed/channel configuration (297 feeds, 16 Telegram channels, 19 YouTube channels)
- `data/` — committed outputs: `digest.json` (per-run summary + material changes), one JSON per collector
