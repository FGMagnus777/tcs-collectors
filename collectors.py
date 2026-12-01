"""Extra collectors for Memento Fati: video, channels, federated social, public attention, global news volume,
and the election calendar. Python standard library only. Every collector fails soft and returns None on error."""
import json, re, time, html, urllib.parse
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor

UA_WIKI = "MementoFati/1.0 (https://mementofati.io; theculturedscholar@gmail.com)"


def _clean(s):
    s = html.unescape(re.sub(r"<br\s*/?>", " ", s or ""))
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", s)).strip()


# ---------------- YouTube: public channel feeds ----------------
def youtube(channels, get, parse_feed, classify, now, hours=72):
    def one(c):
        try:
            raw = get(f"https://www.youtube.com/feeds/videos.xml?channel_id={c['id']}")
            out = []
            for e in parse_feed(raw):
                if e["date"] and e["date"] > now - timedelta(hours=hours):
                    tags = classify(e["title"] + " " + e["summary"], e["title"])
                    if tags:
                        out.append({"title": e["title"], "url": e["link"], "channel": c["name"], "group": c["group"],
                                    "published": e["date"].isoformat(), "trackers": tags, **({"state": True} if c.get("state") else {})})
            return c["name"], True, out
        except Exception:
            return c["name"], False, []
    with ThreadPoolExecutor(8) as ex:
        res = list(ex.map(one, channels))
    videos = sorted([v for _, _, vs in res for v in vs], key=lambda v: v["published"], reverse=True)
    return {"ok": sum(ok for _, ok, _ in res), "total": len(channels), "videos": videos[:400]}


# ---------------- Telegram: public channel previews (t.me/s) ----------------
MSG_RX = re.compile(r'data-post="([^"]+)".*?(?:<div class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>)?.*?<time[^>]+datetime="([^"]+)"', re.S)


def telegram(channels, get, classify, now, hours=72):
    def one(c):
        try:
            page = get(f"https://t.me/s/{c['handle']}").decode("utf-8", "replace")
            out = []
            for block in page.split('<div class="tgme_widget_message_wrap')[1:]:
                post = re.search(r'data-post="([^"]+)"', block)
                when = re.search(r'<time[^>]+datetime="([^"]+)"', block)
                body = re.search(r'<div class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', block, re.S)
                if not (post and when and body):
                    continue
                d = datetime.fromisoformat(when.group(1)).astimezone(timezone.utc)
                text = _clean(body.group(1))
                if d < now - timedelta(hours=hours) or len(text) < 25:
                    continue
                tags = classify(text)
                if tags:
                    out.append({"text": text[:300] + ("…" if len(text) > 300 else ""), "url": f"https://t.me/{post.group(1)}",
                                "channel": c["name"], "kind": c["kind"], "published": d.isoformat(), "trackers": tags})
            return c["name"], True, out
        except Exception:
            return c["name"], False, []
    with ThreadPoolExecutor(6) as ex:
        res = list(ex.map(one, channels))
    seen, posts = set(), []
    for p in sorted([p for _, _, ps in res for p in ps], key=lambda p: p["published"], reverse=True):
        k = (p["channel"], p["text"][:120])
        if k not in seen:
            seen.add(k); posts.append(p)
    return {"ok": sum(ok for _, ok, _ in res), "total": len(channels), "posts": posts[:300]}


# ---------------- Mastodon: hashtag history (mastodon.social's view of the fediverse) ----------------
def mastodon(tags_by_tracker, get):
    out, ok = {}, 0
    for k, tags in tags_by_tracker.items():
        uses = accounts = week = 0
        for t in tags:
            try:
                h = json.loads(get(f"https://mastodon.social/api/v1/tags/{urllib.parse.quote(t)}"))["history"]
                uses += int(h[1]["uses"]); accounts += int(h[1]["accounts"]); week += sum(int(x["uses"]) for x in h[1:8])
                ok += 1
            except Exception:
                pass
            time.sleep(0.3)
        out[k] = {"tags": tags, "uses_yesterday": uses, "accounts_yesterday": accounts, "uses_7d": week}
    return {"ok": ok, "trackers": out} if ok else None


# ---------------- Mastodon: news links people are sharing ----------------
def mastodon_links(get, classify, limit=20):
    """Links Mastodon's own trend system ranks by distinct accounts sharing them in the last day.
    Only the page title, outlet and counts are kept; no accounts or post text."""
    try:
        rows = json.loads(get(f"https://mastodon.social/api/v1/trends/links?limit={limit}"))
    except Exception:
        return None
    out = []
    for r in rows:
        try:
            h = r["history"][0]
            title = (r.get("title") or "").strip()
            if not title:
                continue
            out.append({"title": title[:220], "url": r["url"], "outlet": (r.get("provider_name") or "").strip()[:60],
                        "accounts24": int(h["accounts"]), "uses24": int(h["uses"]), "trackers": classify(title)})
        except Exception:
            continue
    return out or None


# ---------------- Wikipedia: daily pageviews as a public-attention signal ----------------
def wikipedia(articles_by_tracker, now):
    import urllib.request
    end = (now - timedelta(days=1)).strftime("%Y%m%d")
    start = (now - timedelta(days=14)).strftime("%Y%m%d")
    def one(title):
        u = ("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/"
             + urllib.parse.quote(title, safe="") + f"/daily/{start}/{end}")
        try:
            r = urllib.request.Request(u, headers={"User-Agent": UA_WIKI})
            items = json.loads(urllib.request.urlopen(r, timeout=20).read())["items"]
            return title, [[i["timestamp"][:8], i["views"]] for i in items]
        except Exception:
            return title, None
    titles = sorted({t for ts in articles_by_tracker.values() for t in ts})
    with ThreadPoolExecutor(6) as ex:
        series = dict(ex.map(one, titles))
    out = {}
    for k, ts in articles_by_tracker.items():
        rows = []
        for t in ts:
            s = series.get(t)
            if s:
                last7 = sum(v for _, v in s[-7:]); prev7 = sum(v for _, v in s[-14:-7]) or None
                rows.append({"title": t.replace("_", " "), "url": "https://en.wikipedia.org/wiki/" + urllib.parse.quote(t),
                             "series": s, "views_7d": last7, "change_7d": round((last7 / prev7 - 1) * 100, 1) if prev7 else None})
        out[k] = rows
    ok = sum(1 for s in series.values() if s)
    return {"ok": ok, "total": len(titles), "through": end, "trackers": out} if ok else None


# ---------------- Hacker News: story counts (technology community attention) ----------------
def hackernews(queries, get, now):
    since = int((now - timedelta(hours=24)).timestamp())
    out = {}
    for k, qs in queries.items():
        n = 0
        for q in qs:
            try:
                u = ("https://hn.algolia.com/api/v1/search_by_date?tags=story&hitsPerPage=1&query=" + urllib.parse.quote(q)
                     + "&numericFilters=" + urllib.parse.quote(f"created_at_i>{since}"))
                n += int(json.loads(get(u))["nbHits"])
            except Exception:
                pass
        out[k] = {"queries": qs, "stories24": n}
    return out


# ---------------- Open discussion forums: Hacker News, Lobsters, Lemmy (replaces Reddit) ----------------
LEMMY_COMMUNITIES = [("news", "lemmy.world"), ("technology", "lemmy.world"),
                     ("worldnews", "lemmy.ml"), ("europe", "feddit.org"), ("science", "lemmy.world")]
FORUM_HOURS = 48


def forums(get, classify, now, hours=FORUM_HOURS):
    """Top public discussion threads from three open communities with free public feeds. Only the thread title,
    link, community, score and comment count are kept; no usernames or comment text. Each list is ranked inside
    its own community, because scores are not comparable across platforms."""
    cutoff = now - timedelta(hours=hours)
    out, ok = [], {}

    def add(src, community, rows):
        for rank, r in enumerate(rows, 1):
            if r["published"] < cutoff:
                continue
            r.update({"source": src, "community": community, "rank": rank, "trackers": classify(r["title"])})
            r["published"] = r["published"].isoformat(timespec="seconds")
            out.append(r)

    try:  # Hacker News front page via Algolia
        j = json.loads(get("https://hn.algolia.com/api/v1/search?tags=front_page&hitsPerPage=40"))
        rows = [{"title": h["title"].strip()[:200], "url": "https://news.ycombinator.com/item?id=" + h["objectID"],
                 "score": int(h.get("points") or 0), "comments": int(h.get("num_comments") or 0),
                 "published": datetime.fromtimestamp(h["created_at_i"], timezone.utc)} for h in j["hits"] if h.get("title")]
        add("Hacker News", "front page", rows); ok["Hacker News"] = len(rows)
    except Exception:
        pass
    try:  # Lobsters hottest
        j = json.loads(get("https://lobste.rs/hottest.json"))
        rows = [{"title": h["title"].strip()[:200], "url": h["comments_url"], "score": int(h["score"]),
                 "comments": int(h["comment_count"]),
                 "published": datetime.fromisoformat(h["created_at"]).astimezone(timezone.utc)} for h in j[:30]]
        add("Lobsters", "hottest", rows); ok["Lobsters"] = len(rows)
    except Exception:
        pass
    for name, host in LEMMY_COMMUNITIES:  # Lemmy: top posts of the day in large public communities
        try:
            u = (f"https://{host}/api/v3/post/list?sort=TopDay&limit=15&community_name="
                 + urllib.parse.quote(f"{name}@{host}"))
            j = json.loads(get(u))
            rows = []
            for x in j["posts"]:
                po = x["post"]
                if po.get("deleted") or po.get("removed") or x.get("hidden"):
                    continue
                rows.append({"title": po["name"].strip()[:200], "url": po["ap_id"], "score": int(x["counts"]["score"]),
                             "comments": int(x["counts"]["comments"]),
                             "published": datetime.fromisoformat(po["published"].replace("Z", "+00:00")).astimezone(timezone.utc)})
            add("Lemmy", f"{name}@{host}", rows); ok[f"Lemmy {name}@{host}"] = len(rows)
        except Exception:
            pass
        time.sleep(0.5)
    return {"threads": out, "ok": ok} if out else None


# ---------------- GDELT: share of global online news coverage (100+ languages) ----------------
def gdelt(queries, get):
    out, ok = {}, 0
    for k, q in queries.items():
        try:
            u = "https://api.gdeltproject.org/api/v2/doc/doc?mode=timelinevol&timespan=7d&format=json&query=" + urllib.parse.quote(q)
            d = json.loads(get(u, timeout=30))
            pts = d["timeline"][0]["data"]
            daily = {}
            for p in pts:
                day = p["date"][:8]
                daily.setdefault(day, []).append(float(p["value"]))
            series = [[day, round(sum(v) / len(v), 4)] for day, v in sorted(daily.items())]
            out[k] = {"query": q, "series": series}
            ok += 1
        except Exception:
            pass
        time.sleep(9)
    return {"ok": ok, "trackers": out, "note": "Percent of all online news articles monitored by GDELT worldwide that match the query, daily average."} if ok else None


# ---------------- Election calendar (Wikipedia national electoral calendar, with official links) ----------------
MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"]


def _wl(s):
    """Turn [[Target|Label]] into Label and drop templates/refs."""
    s = re.sub(r"<ref[^>]*/>|<ref[^>]*>.*?</ref>", "", s, flags=re.S)
    s = re.sub(r"\{\{[^{}]*\}\}", "", s)
    s = re.sub(r"\[\[(?:[^|\]]*\|)?([^\]]+)\]\]", r"\1", s)
    return re.sub(r"\s+", " ", s).strip(" ,:'\"")


def election_calendar(now):
    import urllib.request
    events = []
    for year in (now.year, now.year + 1):
        try:
            u = f"https://en.wikipedia.org/w/api.php?action=parse&page={year}_national_electoral_calendar&prop=wikitext&format=json&formatversion=2"
            w = json.loads(urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA_WIKI}), timeout=25).read())["parse"]["wikitext"]
        except Exception:
            continue
        month = None
        date_txt = None
        for line in w.splitlines():
            m = re.match(r"==\s*([A-Za-z]+)\s*==", line)
            if m and m.group(1) in MONTHS:
                month = MONTHS.index(m.group(1)) + 1; continue
            if not month or not line.startswith("*"):
                continue
            depth = len(line) - len(line.lstrip("*"))
            body = line.lstrip("* ").strip()
            refs = re.findall(r"<ref[^>]*>(.*?)</ref>", body, re.S)
            ref = next((re.search(r"https?://[^\s|\]}]+", r).group(0) for r in refs if re.search(r"https?://[^\s|\]}]+", r)), None)
            if depth == 1:
                dm = re.match(r"([0-9]{1,2}(?:\s*[–-]\s*[0-9]{1,2})?)\s+[A-Za-z]+(?:\s*[–-]\s*[0-9]{1,2}\s+[A-Za-z]+)?\s*:\s*(.*)", body)
                if not dm:
                    continue
                date_txt, rest = dm.group(1), dm.group(2)
                if not rest.strip():
                    continue
            else:
                rest = body
            if not date_txt:
                continue
            parts = re.split(r"\]\],\s*\[\[", rest, maxsplit=1)
            if len(parts) != 2:
                continue
            country, kind = _wl(parts[0] + "]]"), _wl("[[" + parts[1])
            target = re.match(r"([^|\]]+)", parts[1])
            wiki = "https://en.wikipedia.org/wiki/" + urllib.parse.quote(target.group(1).strip().replace(" ", "_")) if target else None
            first = re.match(r"[0-9]{1,2}", date_txt)
            if first:
                d = datetime(year, month, int(first.group(0)), tzinfo=timezone.utc)
                iso = d.strftime("%Y-%m-%d")
            else:
                d, iso = datetime(year, month, 28, tzinfo=timezone.utc), None
            if now - timedelta(days=21) <= d <= now + timedelta(days=120):
                events.append({"date": iso, "label": f"{date_txt} {MONTHS[month - 1]} {year}", "country": country, "election": kind, "reference": ref, "wiki": wiki})
    if not events:
        return None
    events.sort(key=lambda e: e["date"] or "9999")
    return {"source": "Wikipedia national electoral calendars", "events": events,
            "note": "Dates come from Wikipedia's national electoral calendar and should be confirmed with the election authority. Reference links are the citations listed on Wikipedia; some are official commissions, some are news reports."}


# ---------------- Emerging technology: web3 and AI ----------------
def tech(get, now, prev=None):
    """Free, public data for the AI and web3 trackers. Each block falls back to the previous run if a source fails."""
    import json as _j, re as _re
    from datetime import datetime as _dt, timezone as _tz, timedelta as _td
    prev = prev or {}
    out = {"web3": dict(prev.get("web3", {})), "ai": dict(prev.get("ai", {})), "health": {}}
    w, a = out["web3"], out["ai"]

    def series(rows, key, days=120):
        cut = (now - _td(days=days)).timestamp()
        return [[_dt.fromtimestamp(int(r["date"]), _tz.utc).strftime("%Y-%m-%d"), round(float(key(r)) / 1e9, 2)] for r in rows if int(r["date"]) >= cut]

    try:
        rows = _j.loads(get("https://stablecoins.llama.fi/stablecoincharts/all", 30))
        w["stablecoins"] = {"unit": "USD billions", "points": series(rows, lambda r: r["totalCirculatingUSD"].get("peggedUSD", 0)),
                            "source": "DefiLlama", "url": "https://defillama.com/stablecoins"}
        out["health"]["stablecoins"] = True
    except Exception:
        out["health"]["stablecoins"] = False
    try:
        rows = _j.loads(get("https://api.llama.fi/v2/historicalChainTvl", 30))
        w["tvl"] = {"unit": "USD billions", "points": series(rows, lambda r: r["tvl"]), "source": "DefiLlama", "url": "https://defillama.com/"}
        out["health"]["tvl"] = True
    except Exception:
        out["health"]["tvl"] = False
    try:
        d = _j.loads(get("https://api.coingecko.com/api/v3/global", 30))["data"]
        w["global"] = {"market_cap_usd_b": round(d["total_market_cap"]["usd"] / 1e9, 1),
                       "change_24h": round(d.get("market_cap_change_percentage_24h_usd") or 0, 2),
                       "btc_dominance": round(d["market_cap_percentage"]["btc"], 1),
                       "eth_dominance": round(d["market_cap_percentage"]["eth"], 1),
                       "as_of": _dt.fromtimestamp(d.get("updated_at", now.timestamp()), _tz.utc).isoformat(),
                       "source": "CoinGecko", "url": "https://www.coingecko.com/en/global-charts"}
        out["health"]["coingecko"] = True
    except Exception:
        out["health"]["coingecko"] = False
    try:
        rows = _j.loads(get("https://api.llama.fi/hacks", 30))
        cut = (now - _td(days=90)).timestamp()
        recent = sorted([r for r in rows if int(r.get("date", 0)) >= cut], key=lambda r: -int(r["date"]))
        w["hacks"] = {"total_usd_m": round(sum((r.get("amount") or 0) for r in recent) / 1e6, 1), "count": len(recent),
                      "rows": [{"date": _dt.fromtimestamp(int(r["date"]), _tz.utc).strftime("%Y-%m-%d"), "name": r.get("name"),
                                "amount_m": round((r.get("amount") or 0) / 1e6, 2), "technique": r.get("technique") or r.get("classification"),
                                "chain": ", ".join(r.get("chain") or [])[:40]} for r in sorted(recent, key=lambda r: -(r.get("amount") or 0))[:10]],
                      "source": "DefiLlama hacks database", "url": "https://defillama.com/hacks"}
        out["health"]["hacks"] = True
    except Exception:
        out["health"]["hacks"] = False

    try:
        rows = _j.loads(get("https://huggingface.co/api/models?sort=trendingScore&limit=12", 30))
        a["trending"] = {"rows": [{"id": m["id"], "task": m.get("pipeline_tag") or "", "likes": m.get("likes", 0), "downloads": m.get("downloads", 0),
                                   "url": "https://huggingface.co/" + m["id"]} for m in rows],
                         "source": "Hugging Face", "url": "https://huggingface.co/models?sort=trending"}
        out["health"]["huggingface"] = True
    except Exception:
        out["health"]["huggingface"] = False
    try:
        hist = dict(a.get("arxiv", {}).get("history", []))
        raw = get("https://rss.arxiv.org/rss/cs.AI+cs.LG+cs.CL", 40).decode("utf-8", "replace")
        new = len(_re.findall(r"<arxiv:announce_type>new</arxiv:announce_type>", raw)) or raw.count("<item")
        day = now.strftime("%Y-%m-%d")
        m = _re.search(r"<pubDate>([^<]+)</pubDate>", raw)
        if new:
            hist[day] = new
        a["arxiv"] = {"today": new, "history": sorted(hist.items())[-60:], "categories": "cs.AI, cs.LG, cs.CL",
                      "note": "New papers in the latest daily arXiv announcement for AI, machine learning, and language.",
                      "source": "arXiv", "url": "https://arxiv.org/list/cs.AI/new"}
        out["health"]["arxiv"] = True
    except Exception:
        out["health"]["arxiv"] = False
    return out


# ---------------- Midterms 2026: early vote (UF Election Lab) ----------------
UF_EARLY_CSV = "https://election.lab.ufl.edu/data-downloads/earlyvote/2026/US.csv"


def early_vote(get, now, prev=None):
    """National and state early-vote statistics from the University of Florida Election Lab (Dr. Michael McDonald).
    These are ballots cast, not votes for candidates. Party fields reflect voter registration, not vote choice."""
    import csv as _csv, io as _io
    prev = prev or {}
    try:
        text = get(UF_EARLY_CSV, 40).decode("utf-8", "replace")
        rows = list(_csv.DictReader(_io.StringIO(text)))
    except Exception:
        out = dict(prev); out["ok"] = False
        return out

    def n(r, k):
        v = (r.get(k) or "").strip()
        try:
            return int(float(v)) if v not in ("", "NA") else 0
        except ValueError:
            return 0
    states = []
    for r in rows:
        voted = n(r, "voted_all")
        st = {"st": r.get("state_abbv"), "name": r.get("state"), "voted": voted, "mail": n(r, "accept_all"), "inperson": n(r, "inperson_all"),
              "requested": n(r, "request_all"), "turn_2022": n(r, "turn_2022"), "updated": r.get("last_update") or "",
              "source": (r.get("data_source") or "").strip() if (r.get("data_source") or "").startswith("http") else "",
              "note": "" if (r.get("notes") or "NA") == "NA" else r.get("notes").strip()}
        st["pct_2022"] = round(voted / st["turn_2022"] * 100, 1) if st["turn_2022"] and voted else None
        d, rp, no = n(r, "voted_dem"), n(r, "voted_rep"), n(r, "voted_none")
        if d + rp > 0 and voted:
            st["party"] = {"dem": round(d / voted * 100, 1), "rep": round(rp / voted * 100, 1), "other": round(max(0, voted - d - rp) / voted * 100, 1)}
        states.append(st)
    states.sort(key=lambda s: -s["voted"])
    rep = [s for s in states if s["voted"]]
    nat = {"voted": sum(s["voted"] for s in states), "mail": sum(s["mail"] for s in states), "inperson": sum(s["inperson"] for s in states),
           "requested": sum(s["requested"] for s in states), "states_reporting": len(rep)}
    t22 = sum(s["turn_2022"] for s in rep)
    nat["pct_2022_reporting"] = round(nat["voted"] / t22 * 100, 1) if t22 else None
    hist = dict(prev.get("history", []))
    hist[now.strftime("%Y-%m-%d")] = nat["voted"]
    return {"ok": True, "national": nat, "states": states, "history": sorted(hist.items())[-60:],
            "source": "University of Florida Election Lab (Dr. Michael McDonald)", "url": "https://election.lab.ufl.edu/early-vote/2026-early-voting/",
            "data_url": UF_EARLY_CSV,
            "caveats": ["These are ballots cast or returned, not votes for any candidate.",
                        "Party figures reflect voter registration where states report it, not how anyone voted.",
                        "States report on different schedules and in different ways; some report no early vote data."]}
