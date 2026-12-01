#!/usr/bin/env python3
"""Muse collectors — runner.

Ports Memento Fati's collector stack (FGMagnus777/mementofati scripts/) to this VM and builds on it:
- every item record carries a provenance envelope {source_url, fetched_at, collector};
- outputs land in the collectors state dir as per-collector JSON + one combined digest per run,
  in a captures format the x-reads-sweep / geopolitics monitor can consume;
- an update-feeds-style gate: a full run at most once per ~4h slot (the cron calls every 4h;
  manual re-runs inside the slot exit quietly), and the GDELT block at most twice a day;
- a JSONL run log with per-collector counts, failures and timings.

Egress note (verified by probe, logs/probe-2026-11-30.log): this VM REQUIRES the proxy env vars —
direct connects fail (SSL WRONG_VERSION_NUMBER). urllib tolerates the ambient values; only the
bracketed-IPv6 tokens in no_proxy are stripped (those crash strict parsers such as httpx).

Usage: python3 run_collectors.py [--force]
"""
import json, os, signal, sys, time, traceback
from datetime import datetime, timezone, timedelta
from pathlib import Path

# Sanitize no_proxy contents (drop bracketed tokens) BEFORE importing the engine/urllib paths.
for _v in ("no_proxy", "NO_PROXY"):
    if os.environ.get(_v):
        os.environ[_v] = ",".join(t for t in os.environ[_v].split(",") if "[" not in t)

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import engine            # ported update_feeds.py (headlines, markets, social, truth_social, classify, get)
import collectors as C   # ported collectors.py (telegram, youtube, attention, tech, elections)
try:
    import courtlistener as CL
except ImportError:  # GitHub Actions copy: CourtListener stays local by design
    CL = None

DATA = engine.DATA
NOW = engine.NOW
RUN_TS = NOW.isoformat(timespec="seconds")
FORCE = "--force" in sys.argv
ONLY = sys.argv[sys.argv.index("--only") + 1] if "--only" in sys.argv else None
SKIP = {x.strip() for x in os.environ.get("COLLECTORS_SKIP", "").split(",") if x.strip()}


def enabled(name):
    if name in SKIP:
        return False
    return ONLY is None or ONLY == name
GATE_HOURS = 3 + 50 / 60  # full run at most once per ~4h slot
GDELT_MIN_HOURS = 11      # GDELT at most twice a day

# Per-collector wall-clock guards: one drip-feeding endpoint (GDELT timelinevol was seen
# hanging through the proxy) must never stall the whole stack — a guard trip is recorded
# as that collector's failure and the run continues.
BUDGETS = {"headlines": 900, "channels": 600, "social": 600, "attention": 600,
           "tech": 300, "markets": 300, "elections": 300, "courtlistener": 300}
DEFAULT_BUDGET = 420


class CollectorTimeout(Exception):
    pass


def _alarm_handler(signum, frame):
    raise CollectorTimeout("wall-clock guard tripped")


def load_json(path, default):
    try:
        return json.loads(Path(path).read_text())
    except Exception:
        return default


def save_json(path, obj):
    Path(path).write_text(json.dumps(obj, ensure_ascii=False, indent=1))


def prov(record, collector, source_url=None):
    record["provenance"] = {"source_url": source_url or record.get("url"),
                            "fetched_at": RUN_TS, "collector": collector}
    return record


def main():
    DATA.mkdir(parents=True, exist_ok=True)
    state_path = DATA / "state.json"
    state = load_json(state_path, {"seen_ids": {}, "runs": []})
    last_full = state.get("last_full_run")
    if last_full and not FORCE and not ONLY:
        age_h = (NOW - datetime.fromisoformat(last_full)).total_seconds() / 3600
        if age_h < GATE_HOURS:
            print(f"GATE: full run {age_h:.1f}h ago (< {GATE_HOURS:.1f}h slot); nothing to do.")
            return 0

    t0 = time.time()
    summary = {}   # name -> {ok, count, new, seconds, file, error?}
    new_items = {}  # name -> [ids/urls] capped
    seen = state.setdefault("seen_ids", {})

    def track(name, ids):
        """Return ids not seen before; record them with today's date; prune >14 days."""
        bucket = seen.setdefault(name, {})
        fresh = [i for i in ids if i and i not in bucket]
        today = NOW.strftime("%Y-%m-%d")
        for i in ids:
            if i:
                bucket[i] = today
        cutoff = (NOW - timedelta(days=14)).strftime("%Y-%m-%d")
        seen[name] = {k: v for k, v in bucket.items() if v >= cutoff}
        return fresh

    def run(name, fn):
        t = time.time()
        budget = BUDGETS.get(name, DEFAULT_BUDGET)
        old_handler = signal.signal(signal.SIGALRM, _alarm_handler)
        signal.setitimer(signal.ITIMER_REAL, budget)
        try:
            out = fn()
            out["seconds"] = round(time.time() - t, 1)
            summary[name] = out
            print(f"[{name}] ok={out.get('ok')} count={out.get('count')} new={out.get('new')} ({out['seconds']}s)")
            return out
        except Exception as ex:
            traceback.print_exc()
            msg = f"{type(ex).__name__}: {ex}"
            if isinstance(ex, CollectorTimeout):
                msg = f"CollectorTimeout: exceeded {budget}s wall-clock guard"
            summary[name] = {"ok": False, "count": 0, "new": 0, "seconds": round(time.time() - t, 1),
                             "error": msg}
            print(f"[{name}] FAILED {msg}")
            return summary[name]
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, old_handler)

    get, classify = engine.get, engine.classify

    # ---------- (c) Headlines ----------
    prev_feed = load_json(DATA / "headlines.json", {})
    def do_headlines():
        items, briefs, health = engine.collect_headlines()
        main_health = [h for h in health if not h.get("trial")]
        ok_feeds = sum(h["ok"] for h in main_health)
        if ok_feeds < 5 and prev_feed.get("headlines"):
            return {"ok": False, "count": len(prev_feed["headlines"]), "new": 0, "file": "headlines.json",
                    "error": f"only {ok_feeds} feeds responded; kept previous headlines"}
        for it in items + briefs + engine.NATIVE:
            prov(it, "headlines")
        counts = {}
        for k in engine.TRACKER_META:
            tagged = [h for h in items if k in h["trackers"] and not h.get("older")]
            day = [h for h in tagged if not h.get("state") and datetime.fromisoformat(h["published"]) > NOW - timedelta(hours=24)]
            counts[k] = {"h24": len(day), "h72": len([h for h in tagged if not h.get("state")]),
                         "state24": sum(1 for h in tagged if h.get("state") and datetime.fromisoformat(h["published"]) > NOW - timedelta(hours=24)),
                         "briefs14d": sum(1 for b in briefs if k in b["trackers"] and not b.get("older"))}
        feed = {"collector": "headlines", "fetched_at": RUN_TS, "generated_at": RUN_TS,
                "window_hours": engine.WINDOW_HOURS, "feeds_ok": ok_feeds, "feeds_total": len(main_health),
                "trial_ok": [h["outlet"] for h in health if h.get("trial") and h["ok"]],
                "health": health, "trackers": counts,
                "headlines": items[:2500], "briefs": briefs[:500], "native": engine.NATIVE[:400]}
        save_json(DATA / "headlines.json", feed)
        fresh = track("headlines", [h["id"] for h in items])
        new_items["headlines"] = fresh[:50]
        return {"ok": True, "count": len(items), "new": len(fresh), "file": "headlines.json",
                "feeds_ok": ok_feeds, "feeds_total": len(main_health)}
    run("headlines", do_headlines) if enabled("headlines") else None

    # ---------- (a)+(b) Channels: Telegram, Truth Social, YouTube ----------
    def do_channels():
        youtube = C.youtube(engine.SOURCES.get("youtube", []), get, engine.parse_feed, classify, NOW)
        telegram = C.telegram(engine.SOURCES.get("telegram", []), get, classify, NOW)
        truth = engine.truth_social()
        truth_transport = "direct public API"
        if truth is None:
            truth = engine.truth_social_archive()
            truth_transport = "trumpstruth.org RSS archive"
        truth_ok = truth is not None
        if truth:
            telegram["posts"] = sorted(telegram["posts"] + truth, key=lambda p: p["published"], reverse=True)
        for p in telegram["posts"]:
            prov(p, "telegram" if "Truth Social" not in p.get("channel", "") else "truth_social")
        for v in youtube["videos"]:
            prov(v, "youtube")
        channels = {"collector": "channels", "fetched_at": RUN_TS, "generated_at": RUN_TS,
                    "youtube": youtube, "telegram": telegram,
                    "truth_social_ok": truth_ok,
                    "truth_social": {"ok": truth_ok, "transport": truth_transport,
                                     "fallback": None if truth_ok else "Apify transport",
                                     "note": None if truth_ok else "Direct API and the trumpstruth.org archive feed both failed to answer; blocked is a routine state, no records fabricated."},
                    "note": "Public YouTube uploads and public Telegram channel posts from the past 72 hours that match a tracker. Labels describe each channel's type; official and state channels are primary sources for what governments say, not proof that what they say is true."}
        if youtube["ok"] or telegram["ok"]:
            save_json(DATA / "channels.json", channels)
        fresh_t = track("telegram", [p["url"] for p in telegram["posts"]])
        fresh_y = track("youtube", [v["url"] for v in youtube["videos"]])
        new_items["telegram"] = fresh_t[:50]
        new_items["youtube"] = fresh_y[:50]
        return {"ok": bool(youtube["ok"] or telegram["ok"]),
                "count": len(telegram["posts"]) + len(youtube["videos"]),
                "new": len(fresh_t) + len(fresh_y), "file": "channels.json",
                "telegram_posts": len(telegram["posts"]), "telegram_channels_ok": telegram["ok"],
                "youtube_videos": len(youtube["videos"]), "youtube_channels_ok": youtube["ok"],
                "truth_social_ok": truth_ok}
    run("channels", do_channels) if enabled("channels") else None

    # ---------- (d) Social pulse ----------
    prev_social = load_json(DATA / "social.json", {})
    def do_social():
        social = engine.collect_social()
        if not social["queries_ok"] and prev_social.get("bluesky"):
            social["bluesky"] = prev_social["bluesky"]
            social["bluesky_stale"] = True
        if not social.get("mastodon_links") and prev_social.get("mastodon_links"):
            social["mastodon_links"] = prev_social["mastodon_links"]
            social["mastodon_links_stale"] = True
        social["collector"] = "social"
        social["fetched_at"] = RUN_TS
        for t in social.get("forum_threads", []):
            prov(t, "forums")
        for l in social.get("mastodon_links") or []:
            prov(l, "mastodon_links")
        if social["queries_ok"] or social["forum_threads"]:
            save_json(DATA / "social.json", social)
        fresh = track("forums", [t["url"] for t in social.get("forum_threads", [])])
        new_items["forums"] = fresh[:50]
        return {"ok": bool(social["queries_ok"] or social["forum_threads"]),
                "count": len(social.get("forum_threads", [])), "new": len(fresh), "file": "social.json",
                "bluesky_queries_ok": social["queries_ok"],
                "forum_sources_ok": social.get("forum_sources_ok", {}),
                "mastodon_links": len(social.get("mastodon_links") or [])}
    run("social", do_social) if enabled("social") else None

    # ---------- (e) Attention: Wikipedia, Mastodon tags, HN counts, GDELT (gated) ----------
    prev_att = load_json(DATA / "attention.json", {})
    def do_attention():
        wiki = C.wikipedia(engine.WIKI_ARTICLES, NOW) or prev_att.get("wikipedia")
        masto = C.mastodon(engine.MASTODON_TAGS, get) or prev_att.get("mastodon")
        hn = C.hackernews(engine.HN_QUERIES, get, NOW)
        gd = prev_att.get("gdelt") or {"ok": 0, "trackers": {}}
        try:
            gd_age = (NOW - datetime.fromisoformat(gd["fetched_at"])).total_seconds() / 3600
        except Exception:
            gd_age = 99
        gd_ran = False
        if gd_age >= GDELT_MIN_HOURS:
            gd_new = C.gdelt(engine.GDELT_QUERIES, get)
            gd_ran = True
            if gd_new:
                gd_new["fetched_at"] = RUN_TS
                gd = {**gd_new, "trackers": {**gd.get("trackers", {}), **gd_new["trackers"]}}
                gd["ok"] = len(gd["trackers"])
                gd["fetched_at"] = RUN_TS
                state["last_gdelt"] = RUN_TS
            elif gd.get("trackers"):
                gd["fetched_at"] = (NOW - timedelta(hours=8)).isoformat(timespec="seconds")  # retry in ~3h
        gd = gd if gd.get("trackers") else None
        att = {"collector": "attention", "fetched_at": RUN_TS, "generated_at": RUN_TS,
               "wikipedia": wiki, "mastodon": masto, "hackernews": hn, "gdelt": gd, "gdelt_ran": gd_ran}
        save_json(DATA / "attention.json", att)
        return {"ok": bool(wiki or masto or gd), "count": (wiki or {}).get("ok", 0), "new": 0,
                "file": "attention.json", "wikipedia_ok": (wiki or {}).get("ok"),
                "mastodon_ok": (masto or {}).get("ok"), "gdelt_ok": (gd or {}).get("ok"), "gdelt_ran": gd_ran}
    run("attention", do_attention) if enabled("attention") else None

    # ---------- (f) Tech ----------
    prev_tech = load_json(DATA / "tech.json", {})
    def do_tech():
        tech = C.tech(get, NOW, prev_tech)
        tech["collector"] = "tech"
        tech["fetched_at"] = RUN_TS
        tech["generated_at"] = RUN_TS
        save_json(DATA / "tech.json", tech)
        good = sum(1 for v in tech["health"].values() if v)
        return {"ok": good > 0, "count": good, "new": 0, "file": "tech.json", "health": tech["health"]}
    run("tech", do_tech) if enabled("tech") else None

    # ---------- (g) Markets (Yahoo -> Stooq; no Finnhub key on this side) ----------
    prev_markets = load_json(DATA / "markets.json", {})
    def do_markets():
        series = engine.collect_markets(prev_markets)
        if series:
            save_json(DATA / "markets.json",
                      {"collector": "markets", "fetched_at": RUN_TS, "generated_at": RUN_TS, "series": series})
        return {"ok": bool(series), "count": len(series), "new": 0, "file": "markets.json",
                "last": {s["symbol"]: s.get("last") for s in series}}
    run("markets", do_markets) if enabled("markets") else None

    # ---------- (h) Elections: calendar + UF early vote ----------
    prev_elec = load_json(DATA / "elections.json", {})
    def do_elections():
        cal = C.election_calendar(NOW)
        ev = C.early_vote(get, NOW, prev_elec.get("early_vote"))
        if cal:
            for e in cal["events"]:
                prov(e, "election_calendar", e.get("reference") or e.get("wiki"))
        out = {"collector": "elections", "fetched_at": RUN_TS, "generated_at": RUN_TS,
               "calendar": cal, "early_vote": ev}
        save_json(DATA / "elections.json", out)
        return {"ok": bool(cal or ev.get("ok")), "count": len(cal["events"]) if cal else 0, "new": 0,
                "file": "elections.json", "early_vote_ok": ev.get("ok"),
                "early_voted": (ev.get("national") or {}).get("voted")}
    run("elections", do_elections) if enabled("elections") else None

    # ---------- CourtListener (legal documents, keyless, query-driven) ----------
    def do_courtlistener():
        if CL is None:
            return {"ok": False, "count": 0, "new": 0, "file": "courtlistener.json",
                    "error": "courtlistener module not installed in this copy (local-only collector)"}
        queries = load_json(HERE / "courtlistener_queries.json", [])
        res = CL.courtlistener(queries, get)
        res["collector"] = "courtlistener"
        res["fetched_at"] = RUN_TS
        for r in res["results"]:
            prov(r, "courtlistener")
        if res["ok"]:
            save_json(DATA / "courtlistener.json", res)
        fresh = track("courtlistener", [r["url"] for r in res["results"]])
        new_items["courtlistener"] = fresh[:50]
        return {"ok": res["ok"], "count": len(res["results"]), "new": len(fresh),
                "file": "courtlistener.json", "queries_ok": res.get("queries_ok"),
                "error": res.get("error")}
    run("courtlistener", do_courtlistener) if enabled("courtlistener") else None

    # ---------- Digest + state + run log ----------
    channels = load_json(DATA / "channels.json", {})
    tg_posts = (channels.get("telegram") or {}).get("posts", [])
    new_tg_urls = set(new_items.get("telegram", []))
    material = {
        "new_official_telegram": [
            {"channel": p["channel"], "kind": p.get("kind"), "published": p.get("published"),
             "text": p.get("text", "")[:160], "url": p.get("url")}
            for p in tg_posts if p.get("url") in new_tg_urls][:20],
        "collector_failures": [n for n, s in summary.items() if not s.get("ok")],
        "notes": [],
    }
    headlines_now = load_json(DATA / "headlines.json", {})
    prev_counts = state.get("tracker_h24", {})
    cur_counts = {k: v.get("h24", 0) for k, v in (headlines_now.get("trackers") or {}).items()}
    spikes = []
    for k, v in cur_counts.items():
        pv = prev_counts.get(k)
        if pv is not None and v >= pv + 10 and v >= 15:
            spikes.append({"tracker": k, "h24": v, "prev_h24": pv})
    material["headline_spikes"] = spikes
    state["tracker_h24"] = cur_counts

    duration = round(time.time() - t0, 1)
    if ONLY:  # local single-collector run (e.g. the fetcher's CourtListener): merge, never clobber the fetched digest
        digest = load_json(DATA / "digest.json", {})
        digest.setdefault("collectors", {}).update(summary)
        digest.setdefault("new_items", {}).update(new_items)
        digest["last_local_run"] = {"collector": ONLY, "at": RUN_TS, "duration_s": duration}
        save_json(DATA / "digest.json", digest)
        state["runs"] = (state.get("runs") or [])[-30:] + [{"at": RUN_TS, "duration_s": duration, "mode": f"only:{ONLY}",
                                                           "counts": {n: s_.get("count") for n, s_ in summary.items()}}]
        save_json(state_path, state)
        with open(DATA / "run_log.jsonl", "a") as f:
            f.write(json.dumps({"at": RUN_TS, "duration_s": duration, "mode": f"only:{ONLY}", "collectors": summary}) + "\n")
        print(f"DONE (only={ONLY}) in {duration}s")
        return 0
    digest = {"run_id": NOW.strftime("%Y%m%dT%H%M%SZ"), "started_at": RUN_TS,
              "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "duration_s": duration, "gate": {"full_run": True, "gdelt_ran": summary.get("attention", {}).get("gdelt_ran", False)},
              "collectors": summary, "new_items": new_items, "material": material}
    save_json(DATA / "digest.json", digest)

    state["last_full_run"] = RUN_TS
    state["runs"] = (state.get("runs") or [])[-30:] + [{"at": RUN_TS, "duration_s": duration,
                                                       "counts": {n: s.get("count") for n, s in summary.items()}}]
    save_json(state_path, state)
    with open(DATA / "run_log.jsonl", "a") as f:
        f.write(json.dumps({"at": RUN_TS, "duration_s": duration, "collectors": summary,
                            "material_failures": material["collector_failures"]}) + "\n")
    print(f"DONE in {duration}s — failures: {material['collector_failures'] or 'none'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
