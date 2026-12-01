#!/usr/bin/env python3
"""Muse collectors engine — ported from Memento Fati's update_feeds.py (FGMagnus777/mementofati).

Collects headlines from public RSS feeds and daily market closes, sorts headlines
into trackers by keyword, and writes JSON the sweep pipeline grades from. Standard library only.

Headlines are automated signal: they are listed with outlet and link, never
summarized as fact. Review happens before anything enters a tracker's evidence ledger.

Local changes vs the original: no `compare` module (tier_of is inlined, minus the sponsor map),
no mt.py translation (deferred), no Finnhub (no key on this side; Yahoo -> Stooq only),
no Airtable/X pulse (Perplexity-side), DATA points at the collectors state dir.
"""
import json, os, re, sys, time, html, hashlib
import urllib.request, urllib.parse, urllib.error
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from itertools import zip_longest

ROOT = Path(__file__).resolve().parent
DATA = Path(os.environ.get(
    "COLLECTORS_STATE",
    str(Path.home() / "workspace" / "goals" / "geopolitics-tracker-monitoring" / "hidden_files" / "collectors")))
SOURCES = json.loads((ROOT / "sources.json").read_text())
UA = "Mozilla/5.0 (compatible; MementoFatiFeedReader/1.0; +https://mementofati.io)"
WINDOW_HOURS = 72
NATIVE = []  # native-language pilot items from the latest collection
NOW = datetime.now(timezone.utc)

# Keyword rules per tracker. Patterns are matched case-insensitively against headline and summary.
TRACKERS = {
    "elections": r"\belections?\b|\bballots?\b|\bpolls? (show|suggest|find|open|close)|\bexit polls?\b|\bvoter|\bvoting\b|\bmidterm|\bprimary (race|election|runoff)|\bsnap election|\bre-?elect|\breferendum|\bplebiscite|\brunoff\b|\bvote count|\belectoral|\bknesset (vote|race)|\bpresidential (race|candidate|campaign)|\bturnout\b.{0,40}\b(vote|voters|election|polls)",
    "democracy": r"\bauthoritarian|\bdemocra(cy|tic backsliding)|\bcoup\b|\bmartial law|\bcrackdown (on|against) (protest|opposition|journalis|dissent|media|civil society|press|critics|ngo)|\bpress freedom|\bjournalists? (jailed|arrested|killed|detained)|\bdissident|\bpolitical prisoner|\binternet shutdown|\bterm limit|\bjunta\b|\bautocra|\bsuppress(es|ed|ion)? .{0,20}(opposition|dissent|press)|\brule of law\b|\bjudicial independence",
    "eu-protests": r"(protest|demonstrat|general strike|\briot|farmers.{0,12}protest|\brally|\brallies).{0,60}(france|paris|germany|berlin|spain|madrid|italy|rome|greece|athens|belgium|brussels|netherlands|poland|warsaw|portugal|lisbon|ireland|dublin|serbia|belgrade|georgia|tbilisi|slovakia|hungary|budapest|romania|bulgaria|albania|tirana|kosovo|montenegro|north macedonia|skopje|czech|prague|austria|vienna|denmark|sweden|finland|britain|london|europe|eu\b)|(france|paris|germany|berlin|spain|madrid|italy|rome|greece|athens|belgium|brussels|netherlands|poland|serbia|georgia|tbilisi|slovakia|hungary|romania|bulgaria|albania|tirana|kosovo|montenegro|macedonia|czech|prague|austria|britain|london).{0,40}(protests?|protesters|demonstrat|general strike|\briots?\b|farmers.{0,12}protest|rallies)",
    "markets": r"\boil prices?|\bbrent\b|\bcrude (oil|prices?)|\bopec|\bgold (price|hits|rises|falls|record)|\bstocks?\b(?! up)|\bwall street|\bs&p 500|\bdow jones|\bnasdaq|\bbond yields?|\btreasur(y|ies) yields?|\btariffs?\b|\bthe fed\b|\bfederal reserve|\binterest rates?|\brate (hike|cut)|\bcentral bank|\binflation|\bcommodit(y|ies)|\bequit(y|ies) markets?|\bcurrency\b.{0,30}(falls|rises|slump|record)",
    "brics": r"\bbrics\b|\bde-?dollari[sz]|\bnew development bank|\byuan settlement|\bshanghai cooperation|\bsco summit|\bsco\b|\bbrics pay\b|\bmbridge\b|\bpetro-?yuan|\bdollar dominance|\blocal[- ]currenc(y|ies) .{0,25}(trade|settlement|payment)|\blula\b.{0,60}\b(xi|putin|modi)\b",
    "uae-2071": r"\b(uae|emirati|emirates|abu dhabi|dubai)\b.{0,80}\b(invest|sovereign|fund|ai\b|artificial|diplomat|mars|space|summit|deal|sanction|economy|trade|energy|nuclear|defen[cs]e|treaty|partnership|strategy|mediat|talks|bilateral|stake|acquisition|data cent|chips?|oil|gas|rare earth|port)|\b(invest|sovereign|fund|ai\b|artificial|diplomat|summit|deal|sanction|trade|energy|nuclear|defen[cs]e|treaty|partnership|mediat|stake|acquisition|data cent).{0,80}\b(uae|emirati|abu dhabi|dubai)\b|\bmubadala|\badia\b|\badq\b|\bg42\b|\bmgx\b|\bdp world|\bad ports|\bbin zayed|\bcentennial 2071|\bmbz\b|\bmbr\b|\bmasdar\b|\bmohammed bin rashid",
    "terror-finance": r"\bterror(ism|ist)? financ|\bfinanc(e|ing|ier|iers) .{0,30}(terror|isis|islamic state|al-?qaeda|hamas|hezbollah|houthi|cartel|jihad)|\bhawala|\bmoney laundering|\blaunder(ing|ed)\b.{0,40}(terror|cartel|sanction|drug)|\bfatf\b|\bofac\b|\bsanction(s|ed)? .{0,50}(financ|network|front compan|facilitat|smuggl)|\bdesignat(ed|es|ion) .{0,40}(terror|foreign terrorist)|\b(isis|islamic state|al-?qaeda|al-?shabaab|hamas|hezbollah|houthis?|boko haram|jnim|cartels?)\b.{0,60}\b(funding|funds|financ|cash|ransom|donation|crypto|smuggl|oil sales|taxes|extortion|revenue)|\b(funding|funds|financ|cash|ransom|donation|crypto|smuggl|extortion).{0,60}\b(isis|islamic state|al-?qaeda|al-?shabaab|hamas|hezbollah|houthis?|boko haram|jnim|cartels?)\b|\bkidnap(ping)? for ransom|\bterror(ist)? (group|network)s?.{0,40}(sanction|asset|freeze|seiz)|\bcrypto.{0,30}(sanction|illicit|laundering)",
    "israel-iran-gaza": r"\bisrael|\bgaza|\bhamas\b|\biran\b|\biranian|\btehran|\bnetanyahu|\bidf\b|\bwest bank|\bhostages?\b.{0,40}(gaza|hamas|israel)|\bkhamenei|\birgc\b|\bnuclear (talks|deal|program|site)|\biaea\b|\brafah|\bhezbollah",
    "middle-east": r"\blebanon|\bbeirut|\bsyria|\bdamascus|\byemen|\bhouthi|\bred sea|\bbab el-mandeb|\biraq|\bbaghdad|\bsaudi|\briyadh|\bqatar|\bdoha|\bjordan|\begypt|\bcairo|\boman\b|\bkuwait|\bbahrain|\bkurd|\bgulf states|\bmiddle east",
    "russia-ukraine": r"\bukrain|\bkyiv|\bkiev\b|\bzelensk|\bdonbas|\bdonetsk|\bzaporizhzhia|\bkharkiv|\bcrimea|\bkursk\b|\bpokrovsk|\b(russia|russian|kremlin|putin|moscow)\b.{0,60}\b(war|invasion|invade|strikes?|drones?|missiles?|troops|soldiers|front|frontline|ceasefire|truce|peace (talks|plan|deal)|sanctions|nato|offensive|shell(ing)?|attack)|\b(war|invasion|strikes?|drones?|missiles?|troops|ceasefire|truce|peace (talks|plan|deal)|sanctions|nato|offensive|attack).{0,60}\b(russia|russian|kremlin|putin|moscow)\b",
    "us-russia": r"(trump|white house|washington|witkoff|rubio|vance|u\.s\.).{0,80}(putin|kremlin|moscow|russia|lavrov)|(putin|kremlin|moscow|russia|lavrov).{0,80}(trump|white house|washington|witkoff|rubio|vance|u\.s\.)",
    "religion-culture": r"\breligio|\bchurch(es)?\b|\bpope\b|\bpontiff|\bvatican|\bmosques?\b|\bsynagogue|\btemple mount|\bal-?aqsa|\bchristian|\bmuslims?\b|\bislam(ic)?\b|\bjewish|\bantisemit|\banti-?semit|\bislamophob|\banti-muslim|\bhindu|\bbuddhis|\bprophec|\bapocalyp(se|tic)|\bevangelical|\borthodox church|\bpatriarch|\bholy (site|land|war|see)|\bpilgrim|\bfaith[- ](based|leaders?|groups?|communit)|\bmytholog|\boccult|\besoteric|\bmessian|\bend[- ]times|\barmageddon|\bantichrist|\brapture\b|\bcaliphate|\bmahdi|\bthird temple|\bred heifer|\bblasphem|\bheres(y|ies)|\bapostas|\bsharia|\bchristian nationalis|\bspiritual warfare|\bwitchcraft|\bimams?\b|\brabbis?\b|\bayatollah|\bdalai lama|\bmonaster|\bhajj\b|\bsikh|\bcatholic|\bprotestant|\bsouthern baptist|\bmormon|\blatter-day|\banglican|\barchbishop|\bcardinals?\b|\bsermon|\bscripture|\bbible\b|\bquran|\bkoran|\btorah|\bcult\b|\bexorcis|\bpersecution (of|against) (christian|muslim|jews|believers|minorit)|\breligious (freedom|liberty|persecution|violence|tension|leader)|\bclergy|\bbishops?\b",
    "psi-mind": r"parapsycholog|\bprecogni|\btelepath|extrasensory|remote[- ]viewing|clairvoy|psychic (abilit|experienc|phenomen|function|research)|\bpsi (phenomen|effect|research)|near-death|paranormal|past-life|reincarnat|mediumship|anomalous (cognition|information)|survival of consciousness|intercessory prayer",
    "word-deed": r"no tax on tips|(cut|slash)\w* (energy|electricity) prices|campaign promises?|promise tracker|women's health protection act|broken promise|kept (his|her|their) promise|enhanced premium tax credits?|great healthcare plan|more affordable care act|health freedom accounts?|medicare for more",
    "text-test": r"\bBAAJA\b|bipartisan american affordability|texas v\. blanche|proxy voting.{0,60}quorum|quorum clause|fifth circuit.{0,60}proxy",
    "haiti": r"gang suppression force|\b(haiti|haitians?|port-au-prince)\b.{0,80}\b(gangs?|troops?|soldiers?|military|security|united nations|\bun\b|el salvador|salvadoran|bukele|police|election|humanitarian)|\b(gangs?|troops?|soldiers?|salvadoran|bukele)\b.{0,80}\b(haiti|haitians?|port-au-prince)\b|gang suppression force|viv ansanm|fils-aim[eé]|salvadoran (troops|soldiers|forces|military)|croix-des-bouquets|400 mawozo",
    "companions": r"digital duty of care|\bai companion|companion (chat)?bot|chatbot companion|\breplika\b|character\.ai|\bai (boyfriend|girlfriend|partner|relationship)s?\b|\bai psychosis|chatbot psychosis|ai-(associated|induced|linked) (psychosis|delusion)|delusion.{0,60}chatbot|chatbot.{0,60}delusion|emotional (dependen|reliance|attachment).{0,60}(ai|chatbot)|(ai|chatbot).{0,60}emotional (dependen|reliance|attachment)|anthropomorphic ai|\bmyboyfriendisai|sycophan.{0,40}(chatbot|ai|model)|(chatbots?|\bai\b).{0,60}(minors|teens|children|kids).{0,60}(law|bill|ban|safeguard|sign)|(law|bill|signs?|ban).{0,60}chatbots?.{0,60}(minors|teens|children|kids)",
    "sky-sacred": r"\bartemis (ii|iii|iv|v|accords|program|mission)|\bartemis\b.*\b(moon|lunar|nasa)|\bnasa\b(?!.{0,20}\b(climate|temperature)\b)|\blunar (landing|lander|base|south pole|rover|orbit|mission|surface|regolith)|\bmoon (landing|mission|base|lander|rover)\b|\bspacex\b|\bstarship\b|\bstarlink\b|\bblue origin\b|\bnew glenn\b|united launch alliance|\brocket lab\b|\bmars (mission|colon|rover|sample|orbiter)|\bspace (law|treaty|station|exploration|race|agency|policy|force|command|debris|junk|mining|resources|economy|weather)\b|\bastronaut|\bcosmonaut|\btaikonaut|\bastronom(y|er|ers)\b|\bastrobiolog|\bbiosignature|\bexoplanet|\bextraterrestrial|\balien life|\blife on other planets|\bunidentified (anomalous|aerial)|\bvatican observatory|\bcosmolog|\bmauna kea|\bthirty meter telescope|\bjames webb|\bchandrayaan|\bchang['’]e[- ]?\d|\bchang['’]e\b|\btianwen|\bshenzhou|\btiangong|\blong march\b|\bgaganyaan|\bisro\b|\bjaxa\b|\besa\b(?=.{0,40}(launch|satellite|mission|astronaut|rocket))|\broscosmos|\bhope probe|\bgolden dome|\banti-satellite|\basat\b|\bmega-?constellation|\bsatellite (launch|constellation|network|jamming)|\bnuri rocket|\bartemis\b",
    "case-001": r"shawn ryan|leah files|theleahfiles|sarah adams|renn pfeiffer",
    "case-005": r"harrison,? (ark\.?|arkansas)|\bthom(as)? robb\b|knights party|knights of the ku klux klan|\bboone county\b.{0,60}(klan|kkk|racis)|(klan|kkk).{0,60}\bboone county\b|\bzinc,? (ark|arkansas)|most racist town",
    "case-006": r"section 106 (consultation|review|process)|national historic preservation act|\bnatha\b|\bncai\b|tribal (consultation|sovereignty).{0,60}(permitting|baaja)|(permitting|baaja).{0,60}tribal|\bbaaja\b.{0,80}\b(tribes|tribal|native)|\bhistoric preservation officers?\b",
    "case-007": r"lead azide|iowa army ammunition|\biaaap\b|munirem",
    "ai": r"\bartificial intelligence|\bAI\b|\bdeepfake|\bchatgpt|\bopenai|\banthropic|\bnvidia|\bchip export|\bmachine learning|\bautonomous weapon|\bdrone swarm|\blarge language model|\bllms?\b|\bgpt-?\d|\bgoogle.s? gemini|\bgemini (ai|model|app|ultra|pro|flash|nano|\d)|\bclaude (ai|code|opus|sonnet|haiku|model)|\bdeepseek|\bgenerative ai|\bfrontier model|\bai safety|\bagi\b|\bhumanoid robot|\bhugging face|\bxai\b|\bgrok\b|\bai act\b|\bchatbots?\b|\bneural net|\bai (data cent|chips?|agents?|model|regulation|bubble)|\bdata cent(er|re)s?\b.{0,50}\bai\b",
    "web3": r"\bbitcoin|\bethereum|\bcrypto|\bstablecoin|\bweb3|\bblockchain|\bdefi\b|\bdecentrali[sz]ed finance|\btokeni[sz]|\bnfts?\b|\bdaos?\b|\bcbdc|\bcentral bank digital|\bdigital (euro|yuan|rupee|dollar)\b|\be-cny|\bsolana|\bbinance|\bcoinbase|\btether\b|\busdc\b|\bmica\b|\bgenius act|\bclarity act|\bon-?chain|\bsmart contract|\bxrp\b|\bripple\b|\bsatoshi|\bhalving|\bdigital assets?\b|\bcrypto mining",
}
TRACKER_META = {
    "text-test": ("MF-20", "Scripta Manent"),
    "word-deed": ("MF-21", "Word and Deed"),
    "elections": ("MF-01", "Ballots & Mandates"), "democracy": ("MF-02", "The Democratic Ledger"),
    "eu-protests": ("MF-03", "Europe in the Streets"), "markets": ("MF-04", "Markets & Power"),
    "brics": ("MF-05", "The BRICS Trajectory"), "uae-2071": ("MF-06", "Centennial 2071"),
    "terror-finance": ("MF-07", "Following the Money"), "israel-iran-gaza": ("MF-08", "Israel, Iran & Gaza"),
    "middle-east": ("MF-09", "The Wider Middle East"), "russia-ukraine": ("MF-10", "Russia–Ukraine"),
    "us-russia": ("MF-11", "The Washington–Moscow Question"), "religion-culture": ("MF-12", "Faith, Myth & Meaning"), "psi-mind": ("MF-17", "The Unseen Mind"), "companions": ("MF-18", "The Companion Question"), "haiti": ("MF-19", "The Haiti Question"), "sky-sacred": ("MF-16", "The Sacred Sky"),
    "ai": ("MF-13", "The Algorithmic Front"), "web3": ("MF-15", "The Ledger Frontier"), "case-001": ("CF-001", "The Unaired Episode"), "case-005": ("CF-005", "The Town and the Label"), "case-006": ("CF-006", "Tribal Consultation and Consent"), "case-007": ("CF-007", "The Iowa Lead Azide Aftermath"),
}
RX = {k: re.compile(v, re.I) for k, v in TRACKERS.items()}
# Case-sensitive pass for the short token "AI" so words like "said" never match.
AI_TOKEN = re.compile(r"(?<![A-Za-z])AI(?![A-Za-z])")


def tier_of(outlet, group="", state=False):
    """Simplified local version of compare.tier_of (sponsor map omitted — a Memento Fati site feature)."""
    if state or group == "State-affiliated media":
        return ("state", "")
    if group == "Public broadcaster":
        return ("public", "")
    return ("other", "")


def get(url, timeout=25, ua=None):
    req = urllib.request.Request(url, headers={"User-Agent": ua or UA, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = r.read()
    # Some hosts send gzip even when it was not requested.
    if data[:2] == b"\x1f\x8b":
        import gzip
        data = gzip.decompress(data)
    return data


def clean(s):
    s = html.unescape(re.sub(r"<[^>]+>", " ", s or ""))
    return re.sub(r"\s+", " ", s).strip()


def parse_date(s):
    if not s:
        return None
    s = s.strip()
    try:
        d = parsedate_to_datetime(s)
    except Exception:
        try:
            d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except Exception:
            return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc)


def local(tag):
    return tag.rsplit("}", 1)[-1].lower()


def sanitize(raw):
    """Repair common feed defects: leading junk, control characters, bare ampersands, HTML entities."""
    t = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
    t = t[t.find("<"):] if "<" in t else t
    t = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", t)
    t = re.sub(r"&(?!(amp|lt|gt|quot|apos|#\d+|#x[0-9a-fA-F]+);)", "&amp;", t)
    end = max(t.rfind("</rss>"), t.rfind("</feed>"), t.rfind("</rdf:RDF>"))
    if end > 0:
        t = t[:t.find(">", end) + 1]
    return t.encode("utf-8")


def parse_loose(raw):
    """Last-resort reader for feeds that are not valid XML: pull items out with patterns."""
    t = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
    out = []
    for block in re.findall(r"<(?:item|entry)[\s>].*?</(?:item|entry)>", t, re.S | re.I):
        def tag(name):
            m = re.search(rf"<{name}[^>]*>(.*?)</{name}>", block, re.S | re.I)
            return re.sub(r"^<!\[CDATA\[|\]\]>$", "", m.group(1).strip()) if m else ""
        link = tag("link") or (re.search(r'<link[^>]+href="([^"]+)"', block) or [None, ""])[1]
        f = {"title": clean(tag("title")), "link": html.unescape(link.strip()),
             "date": parse_date(tag("pubDate") or tag("dc:date") or tag("published") or tag("updated")),
             "summary": clean(tag("description") or tag("summary"))[:400]}
        if f["title"] and f["link"].startswith("http"):
            out.append(f)
    if not out:
        raise ValueError("no items")
    return out


def parse_feed(raw):
    try:
        root = ET.fromstring(raw)
    except ET.ParseError:
        try:
            root = ET.fromstring(sanitize(raw))
        except ET.ParseError:
            return parse_loose(raw)
    out = []
    for el in root.iter():
        if local(el.tag) not in ("item", "entry"):
            continue
        f = {"title": "", "link": "", "date": None, "summary": ""}
        for c in el:
            t = local(c.tag)
            if t == "title":
                f["title"] = clean(c.text)
            elif t == "link":
                f["link"] = (c.text or "").strip() or c.attrib.get("href", "")
            elif t in ("pubdate", "date", "published", "issued"):
                f["date"] = f["date"] if f.get("_pub") else parse_date(c.text)
                f["_pub"] = f["date"] is not None
            elif t == "updated" and not f["date"]:
                f["date"] = parse_date(c.text)
            elif t in ("description", "summary") and not f["summary"]:
                f["summary"] = clean(c.text)[:400]
        if f["title"] and f["link"]:
            out.append(f)
    return out


GLOBAL_EXCL = {
    "uae-2071": re.compile(r"\b(petrol|diesel|waterpark|water park|school|holiday|weekend|recipe|restaurant|brunch|wellness|pilates|fitness|gold (rate|price)s?|diwali|visa fine|traffic fines?|weather|rain|ticket prices?)\b|clinical trials?|oil spill|beaches|roadworks|drivers|police|roundabout", re.I),
    "religion-culture": re.compile(r"\b(shopping|ring road|gold prices?|jewell?ery|diwali (dressing|campaign|holiday|shopping)|baptist health|hospital|fashion|campaign ad)\b", re.I),
    "eu-protests": re.compile(r"\b(eurovision|patriot missile|missile (service|maintenance))\b", re.I),
    "terror-finance": re.compile(r"\b(boat strike)\b", re.I),
    "middle-east": re.compile(r"\b(stray dogs?|toddler|waterpark|recipe)\b", re.I),
    "markets": re.compile(r"\b(bitcoin|crypto|ethereum|stablecoin|xrp|usdc|token)\b", re.I),
}
SKY_EXCL = re.compile(r"\b(bts|k-?pop|song|album|lyrics|concert)\b|\b(gpus?|ai chips?|neoclouds?|basis-point|s&p 500|investors rush|trading apps|debt financing|tesla merger|ipo plans)\b|astronomical (turnout|prices?|sums?)", re.I)


SKY_CORE = re.compile(r"\b(nasa|artemis|moon|lunar|mars|astronaut|cosmonaut|taikonaut|spacex|starship|rocket|orbit(al|er)?|space station|iss\b|esa\b|jaxa|isro|exoplanet|telescope|spaceflight|launch(es|ed)? (of|a|the)|satellite|spacecraft|probe|cosmos|comet|asteroid|planet|galaxy|space (law|treaty|force|agency|race|mining|resources|debris|junk))", re.I)
PSI_RESEARCH = re.compile(r"\b(study|studies|researchers?|journal|peer-reviewed|university|meta-analysis|trial|declassified|cia\b|survey|scientists?|published|findings|pew|poll)", re.I)
PSI_EXCL = re.compile(r"horoscope|zodiac|tarot reading|psychic reading|netflix|movie|\bfilm\b|\bseries\b|album|haunted|ghost hunt|reality tv|tv show|lottery|celebrity|\btrailer\b", re.I)
SKY_WAR = re.compile(r"\b(ukrain|russia|kremlin|gaza|iran|israel|hamas|hezbollah|war|invasion|front ?line|ceasefire|sanction|tariff|election)\w*", re.I)


def classify(text_, title=None):
    """Tag a story to the trackers it is about. When a title is given, a tracker only counts if its terms
    appear in the headline, or at least two different terms appear in the headline plus summary, so a single
    passing mention in a summary does not tag a story."""
    tags = []
    for k, rx in RX.items():
        if not rx.search(text_):
            continue
        if title is not None and not rx.search(title):
            hits = {m.group(0).lower() for m in rx.finditer(text_)}
            if len(hits) < 2:
                continue
        tags.append(k)
    if title is not None and "sky-sacred" in tags and SKY_WAR.search(text_) and not SKY_CORE.search(title):
        tags.remove("sky-sacred")
    if "psi-mind" in tags and (not PSI_RESEARCH.search(text_) or PSI_EXCL.search(text_)):
        tags.remove("psi-mind")
    if "sky-sacred" in tags and SKY_EXCL.search(text_):
        tags.remove("sky-sacred")
    for k, rx in GLOBAL_EXCL.items():
        if k in tags and rx.search(text_):
            tags.remove(k)
    if "ai" not in tags and AI_TOKEN.search(text_):
        tags.append("ai")
    return tags


INSTITUTIONAL_DAYS = 14


def gnews_url(query, days):
    """Google News search feed for an outlet whose own feed blocks GitHub's servers. It lists the outlet's own
    headlines (query is site:domain), so the outlet stays the source; links go through Google News."""
    q = urllib.parse.quote_plus(f"{query} when:{days}d")
    return f"https://news.google.com/rss/search?q={q}&hl=en-US&gl=US&ceid=US:en"


_GN_LOCK = __import__("threading").Lock()


def get_gnews(url, ua=None):
    """Google News throttles bursts, so these requests go one at a time with a short pause and a retry."""
    for attempt in range(3):
        with _GN_LOCK:
            time.sleep(0.4)
            try:
                return get(url, ua=ua)
            except urllib.error.HTTPError as ex:
                if ex.code not in (429, 503) or attempt == 2:
                    raise
        time.sleep(4 * (attempt + 1))


def strip_publisher(title, outlet, query=""):
    """Google News appends ' - Publisher' to titles; drop trailing segments that name this outlet or its site."""
    norm = lambda x: re.sub(r"\W+", "", re.sub(r"^the\s+", "", x.lower()))
    toks = lambda x: {w for w in re.findall(r"[a-z]{4,}", x.lower()) if w not in ("news", "online", "english")}
    m = re.search(r"site:(?:[\w-]+\.)*([\w-]+)\.[a-z.]+", query)
    stem = m.group(1) if m else ""
    for _ in range(2):
        head, sep, tail = title.rpartition(" - ")
        if not sep or len(tail.split()) > 6:
            break
        if (stem and stem in norm(tail)) or norm(tail) in norm(outlet) or norm(outlet) in norm(tail) or toks(tail) & toks(outlet):
            title = head
        else:
            break
    return title


def read_source(src):
    """Fetch one feed and return (health, news_items, institutional_items)."""
    institutional = src.get("desk") == "institutional"
    cutoff = NOW - (timedelta(days=INSTITUTIONAL_DAYS) if institutional else timedelta(hours=WINDOW_HOURS))
    news, briefs = [], []
    try:
        days = INSTITUTIONAL_DAYS if institutional else max(1, WINDOW_HOURS // 24)
        query = src.get("gnews")
        entries = None
        if not query:
            try:
                entries = parse_feed(get(src["url"], ua=src.get("ua")))
            except urllib.error.HTTPError as ex:
                if ex.code not in (401, 402, 403, 429):
                    raise
                # Self-healing: a host that starts refusing GitHub's servers is read through Google News instead.
                pu = urllib.parse.urlparse(src["url"])
                seg = [x for x in pu.path.split("/") if x]
                query = "site:" + pu.netloc + ("/" + seg[0] if len(seg) > 1 and "." not in seg[0] and seg[0] not in ("feed", "feeds", "rss") else "")
                src = dict(src, gnews=query)
        if entries is None:
            entries = parse_feed(get_gnews(gnews_url(query, days), src.get("ua")))
            for e in entries:
                e["title"] = strip_publisher(e["title"], src["outlet"], query)
                e["summary"] = ""  # the Google News description only repeats the headline
        stamps = sorted(e["date"] for e in entries if e["date"])
        gaps = [(y - x).total_seconds() for x, y in zip(stamps, stamps[1:])]
        # many consecutive items stamped seconds apart means the feed is stamping build time, not publication time
        suspect = not query and len(stamps) >= 10 and sum(g <= 10 for g in gaps) >= 0.5 * len(gaps)
        for e in entries:
            d = e["date"]
            if not d:
                continue
            if d > NOW + timedelta(minutes=10):
                if d > NOW + timedelta(hours=15):
                    continue
                d = NOW  # some feeds label local time as GMT; never show a future time
            if d < cutoff and not suspect:
                continue
            if src.get("lang"):  # native-language pilot feeds: tagged with the native-language patterns only
                import ml_tags
                tags = ml_tags.classify_ml(e["title"] + " " + e["summary"], src["lang"])
            else:
                tags = classify(e["title"] + " " + e["summary"], e["title"])
            if src.get("local_rx") and re.search(src["local_rx"], e["title"] + " " + e["summary"], re.I):
                tags = sorted(set(tags) | set(src.get("local_tags", [])))  # local outlets: on-topic only when the story matches
            if src.get("tags"):
                tags = sorted(set(tags) | set(src["tags"]))  # dedicated outlets: everything they publish is on-topic
            if not tags:
                continue
            title = re.sub(r"\s+[-|–]\s+" + re.escape(src["outlet"]) + r"$", "", e["title"])
            item = {"title": title, "url": e["link"], "outlet": src["outlet"], "group": src["group"],
                    "published": d.isoformat(), "trackers": tags}
            if src.get("lang"):
                item["lang"] = src["lang"]
                item["title"] = html.unescape(item["title"])
            if suspect:
                item["_suspect"] = True
            # One source of truth: anything the State Media Compared tracker places in the state tier is flagged here too.
            if src.get("state") or tier_of(src["outlet"], src["group"], False)[0] == "state":
                item["state"] = True
            (briefs if institutional else news).append(item)
        h = {"outlet": src["outlet"], "group": src["group"], "ok": True, "items": len(news) + len(briefs)}
        if src.get("gnews"):
            h["via"] = "Google News"
        if suspect:
            h["dates"] = "unreliable feed timestamps; dates checked against article pages and first-seen times"
        return h, news, briefs
    except Exception as ex:
        return {"outlet": src["outlet"], "group": src["group"], "ok": False, "error": type(ex).__name__}, [], []


def collect_headlines():
    from concurrent.futures import ThreadPoolExecutor
    feeds = SOURCES["feeds"]
    trials = SOURCES.get("trial_feeds", [])
    with ThreadPoolExecutor(12) as ex:
        main_res = list(ex.map(read_source, feeds))
        trial_res = list(ex.map(read_source, trials))
    items, briefs, health = {}, {}, []
    for (h, news, br), trial in [(r, False) for r in main_res] + [(r, True) for r in trial_res]:
        if trial:
            h["trial"] = True
        health.append(h)
        for bucket, rows in ((items, news), (briefs, br)):
            for it in rows:
                key = hashlib.sha1(re.sub(r"\W+", "", it["title"].lower()).encode()).hexdigest()[:12]
                if key not in bucket:
                    it["id"] = key
                    bucket[key] = it
    verify_dates(list(items.values()), list(briefs.values()))
    # Pilot: native-language items are kept apart so they never change the English-language counts and charts.
    global NATIVE
    NATIVE = sorted([i for i in items.values() if i.get("lang")], key=lambda x: x["published"], reverse=True)
    items = {k: v for k, v in items.items() if not v.get("lang")}
    for h in list(items.values()) + NATIVE:  # funding tier (state/public), local tier_of
        t, sp = tier_of(h["outlet"], h.get("group", ""), h.get("state"))
        if t != "other":
            h["tier"] = t
            if sp:
                h["sponsor"] = sp
    def order(d):
        rows = list(d.values())
        fresh = sorted([r for r in rows if not r.get("older")], key=lambda x: x["published"], reverse=True)
        old = sorted([r for r in rows if r.get("older")], key=lambda x: x["published"], reverse=True)
        return fresh + old[:150]
    return order(items), order(briefs), health


URL_DATE = re.compile(r"/(20\d{2})[/-](0[1-9]|1[0-2])(?:[/-](0[1-9]|[12]\d|3[01]))?(?:/|$|-)")
PAGE_DATE = [re.compile(p, re.I) for p in (
    r'<meta[^>]+(?:property|name|itemprop)=["\'](?:article:published_time|og:published_time|datePublished|pubdate|publishdate|publish-date|parsely-pub-date|sailthru\.date|dc\.date(?:\.issued)?|date)["\'][^>]+content=["\']([^"\']+)',
    r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:property|name|itemprop)=["\'](?:article:published_time|datePublished|pubdate|parsely-pub-date)',
    r'"datePublished"\s*:\s*"([^"]+)"',
    r'<time[^>]+datetime=["\']([^"\']+)')]


def page_date(url, strong_only=False):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; MementoFatiFeedReader/1.0; +https://mementofati.io)", "Range": "bytes=0-200000"})
        with urllib.request.urlopen(req, timeout=10) as r:
            page = r.read(200000).decode("utf-8", "replace")
        for rx in (PAGE_DATE[:3] if strong_only else PAGE_DATE):
            m = rx.search(page)
            if m:
                d = parse_date(m.group(1))
                if d and d.year >= 2000:
                    return d
    except Exception:
        pass
    return None


def verify_dates(news, briefs):
    """Make sure 'published' reflects when an article was actually published, not when a feed last touched it.
    Items older than their window are kept only as flagged older items; undatable items from unreliable feeds are flagged too."""
    from concurrent.futures import ThreadPoolExecutor
    path = DATA / "seen.json"
    store = json.loads(path.read_text()) if path.exists() else {}
    seen, known_feeds = store.get("urls", {}), set(store.get("feeds", []))
    rows = [(r, False) for r in news] + [(r, True) for r in briefs]
    sus = [r["url"] for r, _ in rows if r.get("_suspect") and r["url"] not in seen][:250]
    rest = [r["url"] for r, _ in rows if not r.get("_suspect") and r["url"] not in seen][:max(0, 450 - len(sus))]
    found = {}
    with ThreadPoolExecutor(16) as ex:
        if sus:
            found.update({u: d for u, d in zip(sus, ex.map(page_date, sus)) if d})
        if rest:
            found.update({u: d for u, d in zip(rest, ex.map(lambda u: page_date(u, True), rest)) if d})
    now_s = NOW.isoformat(timespec="seconds")
    for r, inst in rows:
        window = timedelta(days=INSTITUTIONAL_DAYS) if inst else timedelta(hours=WINDOW_HOURS)
        url, suspect = r["url"], r.pop("_suspect", False)
        rec = seen.get(url)
        if rec is None:
            rec = {"first_seen": now_s}
            if url in found:
                rec["page_date"] = found[url].isoformat()
            elif suspect and r["outlet"] not in known_feeds:
                rec["undated"] = True  # already in an unreliable feed when we started watching it
            seen[url] = rec
        rec["last_seen"] = now_s
        d = datetime.fromisoformat(r["published"])
        first = datetime.fromisoformat(rec["first_seen"])
        pdate = datetime.fromisoformat(rec["page_date"]) if rec.get("page_date") else None
        if pdate and suspect:
            d = pdate
        elif pdate and pdate < d - timedelta(days=3):
            d = pdate  # the article page says it is much older than the feed claims
        elif suspect:
            d = first  # the feed's own time can't be trusted; first appearance is the best estimate
        elif d > first + timedelta(hours=24):
            d = first  # the feed re-dated an article we had already seen
        m = URL_DATE.search(url)
        if m:
            ud = datetime(int(m.group(1)), int(m.group(2)), int(m.group(3) or 28), tzinfo=timezone.utc)
            if ud < d - timedelta(days=3):
                d = ud
        r["published"] = d.isoformat()
        if rec.get("undated"):
            r["older"], r["undated"], r["original"] = True, True, None
        elif d < NOW - window:
            r["older"] = True
            r["original"] = d.strftime("%b %Y") if d < NOW - timedelta(days=60) else d.strftime("%b %d, %Y").replace(" 0", " ")
    known_feeds |= {r["outlet"] for r, _ in rows}
    cutoff = (NOW - timedelta(days=30)).isoformat()
    seen = {u: v for u, v in seen.items() if v.get("last_seen", v["first_seen"]) > cutoff}
    path.write_text(json.dumps({"feeds": sorted(known_feeds), "urls": seen}, separators=(",", ":")))


def yahoo(symbol):
    raw = get(f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?range=3mo&interval=1d")
    r = json.loads(raw)["chart"]["result"][0]
    ts, closes = r["timestamp"], r["indicators"]["quote"][0]["close"]
    tz = timezone(timedelta(seconds=r["meta"].get("gmtoffset", 0)))
    pts = [[datetime.fromtimestamp(t, tz).strftime("%Y-%m-%d"), round(c, 2)] for t, c in zip(ts, closes) if c is not None]
    return pts, r["meta"].get("regularMarketPrice")


def stooq(symbol):
    s = symbol.lower().replace("-usd", "usd").replace("btcusd", "btcusd")
    s = s if s.endswith("usd") else s + ".us"
    rows = get(f"https://stooq.com/q/d/l/?s={s}&i=d").decode().strip().splitlines()[1:]
    pts = [[r.split(",")[0], round(float(r.split(",")[4]), 2)] for r in rows[-66:]]
    return pts, pts[-1][1]


def collect_markets(previous):
    out = []
    for m in SOURCES["markets"]:
        pts, src = None, None
        for fn, name in ((yahoo, "Yahoo Finance"), (stooq, "Stooq")):
            try:
                pts, last = fn(m["symbol"])
                src = name
                if pts:
                    break
            except Exception:
                pts = None
        if not pts:
            old = next((x for x in previous.get("series", []) if x["symbol"] == m["symbol"]), None)
            if old:
                old["stale"] = True
                out.append(old)
            continue
        out.append({**m, "source": src, "points": pts, "last": pts[-1][1], "first": pts[0][1],
                    "change_3m": round((pts[-1][1] / pts[0][1] - 1) * 100, 2),
                    "change_1d": round((pts[-1][1] / pts[-2][1] - 1) * 100, 2) if len(pts) > 1 else None,
                    "as_of": pts[-1][0]})
    return out


SOCIAL_QUERIES = {
    "elections": ["election", "midterms"], "democracy": ["authoritarianism", "democracy"],
    "eu-protests": ["Europe protest", "EU protests"], "markets": ["oil prices", "bitcoin", "stock market"],
    "brics": ["BRICS"], "uae-2071": ["UAE", "Abu Dhabi"], "terror-finance": ["terrorism", "ISIS"],
    "israel-iran-gaza": ["Gaza", "Iran", "Israel"], "middle-east": ["Lebanon", "Syria", "Yemen"],
    "russia-ukraine": ["Ukraine"], "us-russia": ["Trump Putin"], "religion-culture": ["religion", "Christian nationalism"], "sky-sacred": ["Artemis moon", "extraterrestrial life"],
    "ai": ["artificial intelligence", "AI regulation", "OpenAI", "AI safety"],
    "web3": ["crypto", "stablecoin", "web3"],
    "companions": ["AI companion", "AI psychosis", "Replika"],
    "word-deed": ["Trump electricity prices promise", "campaign promises kept broken", "ACA premium tax credits Congress"],
    "text-test": ["BAAJA permitting bill", "House proxy voting quorum ruling"],
    "haiti": ["Haiti gangs", "Bukele Haiti", "Gang Suppression Force"],
    "case-001": ["Shawn Ryan", "Leah Files", "Sarah Adams"],
    "case-005": ["Harrison Arkansas", "Thomas Robb", "Knights Party"],
    "case-006": ["BAAJA tribal consultation", "Section 106 tribal historic preservation"],
    "case-007": ["Iowa lead azide", "Iowa Army Ammunition Plant"],
}


def bluesky_count(q, since):
    """Total matching public posts in the window, as reported by Bluesky search (capped at 10,000)."""
    url = ("https://api.bsky.app/xrpc/app.bsky.feed.searchPosts?limit=1&lang=en&q="
           + urllib.parse.quote(q) + "&since=" + since)
    for attempt in range(3):
        try:
            r = json.loads(get(url))
            return int(r.get("hitsTotal") or len(r.get("posts", [])))
        except Exception:
            time.sleep(3 * (attempt + 1))
    raise RuntimeError("bluesky")


def collect_social():
    since = (NOW - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ")
    pulse, ok = {}, 0
    bsky_down = False  # local addition: if the first tracker's queries all fail, stop hammering a blocked host
    for k, qs in SOCIAL_QUERIES.items():
        total, capped, fails = 0, False, 0
        for q in qs:
            if bsky_down:
                fails += 1
                continue
            try:
                n = bluesky_count(q, since)
                total += n
                capped = capped or n >= 10000
                ok += 1
            except Exception:
                fails += 1
            time.sleep(1.0)
        if ok == 0 and fails == len(qs):
            bsky_down = True
        pulse[k] = {"bluesky24": total, "capped": capped, "queries": qs, "error": fails == len(qs)}
    try:
        import collectors as _C
        mlinks = _C.mastodon_links(get, classify) or []
    except Exception:
        mlinks = []
    try:
        fr = _C.forums(get, classify, NOW)
    except Exception:
        fr = None
    return {"generated_at": NOW.isoformat(timespec="seconds"), "window_hours": 24, "queries_ok": ok,
            "bluesky": pulse, "forum_threads": (fr or {}).get("threads", []), "forum_sources_ok": (fr or {}).get("ok", {}), "mastodon_links": mlinks,
            "note": "Counts of public Bluesky posts matching each tracker's search terms in the past 24 hours (Bluesky reports at most 10,000 per term). Forum threads come from Hacker News, Lobsters and public Lemmy communities; Reddit is archived, not collected. Individual users are never named."}


MASTODON_TAGS = {
    "elections": ["election", "midterms"], "democracy": ["democracy", "authoritarianism"], "eu-protests": ["protest", "generalstrike"],
    "markets": ["stockmarket", "bitcoin", "oil"], "brics": ["brics"], "uae-2071": ["uae", "dubai"], "terror-finance": ["terrorism"],
    "israel-iran-gaza": ["gaza", "israel", "iran"], "middle-east": ["syria", "lebanon", "yemen"], "russia-ukraine": ["ukraine", "russia"],
    "us-russia": ["putin", "trump"], "religion-culture": ["religion", "christiannationalism"], "sky-sacred": ["space", "spaceflight", "astronomy"], "ai": ["ai", "artificialintelligence", "llm"], "web3": ["web3", "crypto", "bitcoin", "ethereum"],
}
WIKI_ARTICLES = {
    "elections": ["2026_United_States_elections", "2026_United_States_Senate_elections", "2026_United_States_House_of_Representatives_elections", "2028_United_States_presidential_election", "List_of_elections_in_2026"],
    "democracy": ["Authoritarianism", "Democratic_backsliding", "Freedom_House"],
    "eu-protests": ["Protests_against_Donald_Trump", "General_strike"],
    "markets": ["Bitcoin", "Cryptocurrency", "Federal_Reserve", "Price_of_oil", "Stock_market"],
    "brics": ["BRICS", "New_Development_Bank"],
    "uae-2071": ["United_Arab_Emirates", "Mohamed_bin_Zayed_Al_Nahyan", "Abu_Dhabi"],
    "terror-finance": ["Islamic_State", "Hezbollah", "Terrorism", "Terrorism_financing"],
    "israel-iran-gaza": ["Gaza_war", "Hamas", "Israel", "Iran", "Benjamin_Netanyahu", "Ali_Khamenei"],
    "middle-east": ["Houthis", "Syria", "Lebanon"],
    "russia-ukraine": ["Russo-Ukrainian_war", "Volodymyr_Zelenskyy", "Vladimir_Putin", "Peace_negotiations_in_the_Russian_invasion_of_Ukraine"],
    "us-russia": ["Russia–United_States_relations", "Donald_Trump", "Vladimir_Putin"],
    "religion-culture": ["Pope_Leo_XIV", "Christian_nationalism", "Antisemitism", "Islamophobia", "Religion"],
    "sky-sacred": ["Artemis_program", "Artemis_Accords", "Vatican_Observatory", "Extraterrestrial_life"],
    "ai": ["Artificial_intelligence", "Artificial_general_intelligence", "Generative_artificial_intelligence", "OpenAI", "Nvidia", "Large_language_model"],
    "web3": ["Bitcoin", "Ethereum", "Stablecoin", "Decentralized_finance", "Central_bank_digital_currency", "Web3"],
    "case-001": ["Shawn_Ryan_(podcaster)"],
    "case-005": ["Harrison,_Arkansas", "Thomas_Robb"],
}
HN_QUERIES = {"ai": ["AI", "LLM", "OpenAI"], "web3": ["bitcoin", "crypto", "stablecoin"], "markets": ["stock market"], "democracy": ["censorship", "surveillance"]}
GDELT_QUERIES = {
    "elections": "election", "democracy": "authoritarianism OR \"democratic backsliding\"", "eu-protests": "protest europe",
    "markets": "\"oil prices\" OR \"stock market\"", "brics": "BRICS", "uae-2071": "\"United Arab Emirates\"",
    "terror-finance": "\"terrorist financing\" OR \"Islamic State\"", "israel-iran-gaza": "Gaza OR Iran OR Israel",
    "middle-east": "Syria OR Lebanon OR Yemen", "russia-ukraine": "Ukraine", "us-russia": "Trump Putin",
    "religion-culture": "religion OR church OR mosque", "sky-sacred": "Artemis OR NASA OR \"extraterrestrial life\"", "ai": "\"artificial intelligence\"", "web3": "cryptocurrency OR bitcoin OR stablecoin",
}


# ---------------- Truth Social: public Mastodon-compatible API (ported per spec addition) ----------------
TRUTH_ACCOUNTS = [{"name": "Donald J. Trump", "id": "107780257626128497"}]


def truth_social():
    out = []
    for a in TRUTH_ACCOUNTS:
        try:
            rows = json.loads(get(f"https://truthsocial.com/api/v1/accounts/{a['id']}/statuses?limit=20&exclude_replies=true"))
            for r in rows:
                text_ = clean(r.get("content", ""))
                d = parse_date(r.get("created_at"))
                if text_ and d and d > NOW - timedelta(hours=72):
                    out.append({"text": text_[:300] + ("…" if len(text_) > 300 else ""), "url": r.get("url"), "channel": a["name"] + " on Truth Social",
                                "kind": "Official account, sitting U.S. president", "published": d.isoformat(), "trackers": classify(text_)})
        except Exception:
            return None
    return out

# ---------------- Truth Social fallback: Trump's Truth archive RSS (added 2026-12-01, Felicia's direction) ----------------
# The direct API is refused (403) from this VM and from GitHub runners. The archive at
# trumpstruth.org (Defending Democracy Together) republishes every @realDonaldTrump post within
# minutes and preserves the original status URL/ID in truth: namespace extensions, so the record
# shape is identical -- only the transport changes (Signal and Record rule). Media-only posts
# (video with no text in the feed) are skipped here; their transcripts live on the archive's
# status pages and belong to the media desk, not this text lane.
TRUTH_ARCHIVE_FEED = "https://www.trumpstruth.org/feed"


def truth_social_archive():
    out = []
    try:
        raw = get(TRUTH_ARCHIVE_FEED)
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", "replace")
        items = re.findall(r"<item>(.*?)</item>", raw, re.S)
        for it in items:
            dm = re.search(r"<description><!\[CDATA\[(.*?)\]\]></description>", it, re.S)
            text_ = clean(dm.group(1)) if dm else ""
            if text_ in ("", "View video", "View image"):
                continue
            pm = re.search(r"<pubDate>(.*?)</pubDate>", it)
            d = parse_date(pm.group(1)) if pm else None
            om = re.search(r"<truth:originalUrl>(.*?)</truth:originalUrl>", it)
            url = om.group(1) if om else None
            rm = re.search(r"<archive:removed>(.*?)</archive:removed>", it)
            if rm and rm.group(1).strip() == "true":
                continue
            if text_ and d and d > NOW - timedelta(hours=72):
                out.append({"text": text_[:300] + ("\u2026" if len(text_) > 300 else ""), "url": url, "channel": "Donald J. Trump on Truth Social",
                            "kind": "Official account, sitting U.S. president", "published": d.isoformat(), "trackers": classify(text_)})
    except Exception:
        return None
    return out

