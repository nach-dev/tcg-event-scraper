"""Calendar-first Raven Forge feed. Never guess individual event URLs."""
import asyncio
import re
import unicodedata
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse, parse_qs
from zoneinfo import ZoneInfo
import orjson
from bs4 import BeautifulSoup
from playwright.async_api import async_playwright
from scrapers import fetch_html, RAVEN_FORGE_CALENDAR_ICS_URL, raven_forge_pokemon_url
from bandai_scraper import scan_bandai
from challonge_scraper import scan_challonge, is_detail as challonge_detail, COMMUNITY as CHALLONGE
from wizards_scraper import scan_wizards, is_detail as wizards_detail
from pokemon_scraper import scan_pokemon, is_detail as pokemon_detail
from icalendar import Calendar
from recurring_ical_events import of

TZ = ZoneInfo("America/New_York")
BANDAI = "https://www.bandai-tcg-plus.com/event?organizer_id=1744&organizer_name=Raven%20Forge%20Games"
WIZARDS = "https://locator.wizards.com/search?searchType=stores&query=132+S+Steele+St%2C+Sanford%2C+NC%2C+27330%2C+US&distance=10&storeId=14156&page=1"
SOURCES = {
    "Dice Throne": CHALLONGE,
    "Magic: The Gathering": WIZARDS, "Dungeons & Dragons": WIZARDS,
    "Pokémon": raven_forge_pokemon_url(), "One Piece": BANDAI,
    "Gundam Card Game": BANDAI,
    "Disney Lorcana": "https://tcg.ravensburgerplay.com/stores/d9a4caf9-daf1-43d2-8c26-83879cccd8a9",
    "Riftbound": "https://playriftbound.com/en-US/events?lat=35.469829499999996&lng=-79.2099497&distance=8047",
}

def norm(s):
    return re.sub(r"[^a-z0-9]+", " ", unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()).strip()

def game(s):
    n = norm(s)
    for pattern, name in [
        (r"\bdice throne\b", "Dice Throne"), (r"\bone piece\b", "One Piece"), (r"\bgundam\b", "Gundam Card Game"),
        (r"\blorcana\b", "Disney Lorcana"), (r"\bpokemon\b", "Pokémon"),
        (r"\briftbound\b|\bnexus night\b", "Riftbound"),
        (r"\bd d\b|\bdnd\b|\bdungeons\b|\badventurers league\b", "Dungeons & Dragons"),
        (r"\bmagic\b|\bmtg\b|\bcommander\b|\bcedh\b|\bmodern\b|\bpauper\b|\bstandard\b|\brcq\b", "Magic: The Gathering"),
    ]:
        if re.search(pattern, n):
            return name
    return "Community Event"

def direct(url, g):
    p = urlparse(url)
    if p.scheme != "https" or p.username or p.password:
        return False
    h, path = p.hostname, p.path.lower()
    q = parse_qs(p.query)
    if g in ("Magic: The Gathering", "Dungeons & Dragons"):
        return wizards_detail(url)
    if g in ("One Piece", "Gundam Card Game"):
        return h in ("www.bandai-tcg-plus.com", "bandai-tcg-plus.com") and bool(re.search(r"/event/[a-z0-9-]+", path) or q.get("event_id"))
    if g == "Dice Throne":
        return challonge_detail(url)
    if g == "Pokémon":
        return pokemon_detail(url)
    if g == "Disney Lorcana":
        return h == "tcg.ravensburgerplay.com" and bool(re.search(r"/events/[a-z0-9-]+", path))
    if g == "Riftbound":
        return h == "playriftbound.com" and bool(re.search(r"/events/[a-z0-9-]+", path))
    return False

async def calendar_rows():
    cal = Calendar.from_ical(await fetch_html(RAVEN_FORGE_CALENDAR_ICS_URL))
    today = datetime.now(TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    rows = []
    for e in of(cal).between(today, today + timedelta(days=60)):
        if str(e.get("STATUS", "")).upper() == "CANCELLED":
            continue
        title = str(e.get("SUMMARY", ""))
        if not title or "star wars" in norm(title):
            continue
        start = e.decoded("DTSTART")
        timed = isinstance(start, datetime)
        if timed:
            start = start.astimezone(TZ) if start.tzinfo else start.replace(tzinfo=TZ)
        day = start.date() if timed else start
        if day < today.date():
            continue
        g = game(title)
        raw = str(e.get("DESCRIPTION", ""))
        soup = BeautifulSoup(raw, "html.parser")
        links = [a.get("href", "") for a in soup.select("a[href]")]
        links += re.findall(r"https://[^\s<>\"']+", soup.get_text(" "))
        links += [str(e.get("URL", ""))]
        explicit = sorted({u.rstrip(".,)") for u in links if direct(u.rstrip(".,)"), g)})
        rows.append(dict(calendar_event_id=str(e.get("UID", "")) + ":" + start.isoformat(),
            event_name=title, game_type=g, event_type="Play - Store Calendar",
            event_date=day.isoformat(), event_date_display=day.strftime("%b %d, %Y"),
            event_time_display=start.strftime("%-I:%M %p") if timed else None,
            start_time=start.strftime("%H:%M") if timed else None, start_datetime=start.isoformat(),
            all_day=not timed, event_description=soup.get_text(" ", strip=True),
            source_site="Raven Forge Games Calendar", source_url="https://www.ravenforgegames.com/",
            location_text="132 S. Steele St., Sanford, NC 27330", verified_store=True,
            registration_url=explicit[0] if len(explicit)==1 else None,
            match_status="calendar_link" if len(explicit)==1 else "unmatched",
            fallback_url=SOURCES.get(g)))
    return list({r["calendar_event_id"]:r for r in rows}.values())

async def candidates(browser, url, games):
    if url == CHALLONGE:
        return await scan_challonge(browser, url)
    if url == WIZARDS:
        return await scan_wizards(browser, url, game)
    if url == BANDAI:
        return await scan_bandai(browser, url)
    if games == ["Pokémon"]:
        return await scan_pokemon(browser, url)
    page = await browser.new_page(locale="en-US", timezone_id="America/New_York")
    try:
        await page.goto(url, wait_until="domcontentloaded", timeout=45000)
        await page.wait_for_timeout(9000)
        found = []
        for frame in page.frames:
            try:
                links = await frame.locator("a[href]").evaluate_all("""els => els.map(a => {
                    let card = a;
                    for(let i=0;i<5 && card.parentElement;i++){
                        if(card.innerText.length>100 && card.innerText.length<900) break;
                        card=card.parentElement;
                    }
                    return {url:a.href, text:card.innerText, label:a.innerText};
                })""")
            except Exception:
                continue
            for link in links:
                txt = link["text"]
                if len(txt)>900 or "raven forge" not in norm(txt):
                    continue
                g = game(txt)
                if len(games)==1 and g=="Community Event":
                    g=games[0]
                if g in games and direct(link["url"], g):
                    found.append(dict(game=g, url=link["url"], text=txt, label=link["label"]))
        if "Riftbound" in games:
            for c in found:
                print("Riftbound candidate:",c["url"],repr(c["text"][:900]))
        return found
    finally:
        await page.close()

def matches(row, c):
    if row["game_type"] != c["game"] or not row["start_time"]:
        return False
    dt = datetime.fromisoformat(row["event_date"])
    t = datetime.strptime(row["start_time"], "%H:%M")
    text = " ".join(c["text"].lower().split())
    dates = [dt.strftime("%Y-%m-%d"), dt.strftime("%m/%d/%Y"), dt.strftime("%-m/%-d/%Y"),
             dt.strftime("%b %-d"), dt.strftime("%B %-d")]
    if not any(re.search(r"(?<!\w)"+re.escape(d.lower())+r"(?!\d)", text) for d in dates):
        return False
    times = [t.strftime("%-I:%M %p").lower(), t.strftime("%I:%M %p").lower(), row["start_time"]]
    if not any(re.search(r"(?<!\d)"+re.escape(v)+r"(?!\d)", text) for v in times):
        return False
    # Bandai uses standardized titles, unlike the store calendar.
    if c["game"] in ("One Piece", "Gundam Card Game"):
        return direct(c["url"], c["game"]) and "raven forge" in norm(c["text"])
    if c["game"] == "Riftbound":
        words = set(norm(row["event_name"]).split()) - {"riftbound","night","nights","weekly","event"}
        return direct(c["url"], c["game"]) and "raven forge" in norm(c["text"]) and bool(words) and words.issubset(set(norm(c["text"]).split()))
    if c["game"] == "Pokémon":
        return direct(c["url"], c["game"]) and "raven forge" in norm(c["text"])
    if c["game"] == "Dungeons & Dragons":
        return direct(c["url"], c["game"]) and "raven forge" in norm(c["text"])
    # Require meaningful title agreement, not just same game and time.
    stop = set("the a an event games game tcg card raven forge weekly play tournament".split())
    words = set(norm(row["event_name"]).split()) - stop
    words -= set(norm(row["game_type"]).split())
    return bool(words) and words.issubset(set(norm(c["text"]).split()))

async def build():
    rows = await calendar_rows()  # fail rather than overwrite with empty on network error
    if not rows:
        raise RuntimeError("Calendar returned no upcoming events; preserving previous feed")
    out = Path("site/data/raven-forge-events.json")
    previous = {}
    if out.exists():
        previous = {r["calendar_event_id"]: r for r in orjson.loads(out.read_bytes()).get("events", [])}
    groups = {}
    for g,u in SOURCES.items():
        groups.setdefault(u, []).append(g)
    diagnostics = []
    all_candidates = []
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        try:
            results = await asyncio.gather(*(candidates(browser,u,g) for u,g in groups.items()), return_exceptions=True)
            for (u,g), result in zip(groups.items(), results):
                diagnostics.append(dict(games=g,url=u,status="error" if isinstance(result,Exception) else "scanned",candidate_count=0 if isinstance(result,Exception) else len(result)))
                if not isinstance(result,Exception):
                    all_candidates.extend(result)
        finally:
            await browser.close()
    failed_games = {g for d in diagnostics if d["status"] == "error" or d["candidate_count"] == 0 for g in d["games"]}
    for g in ("One Piece","Gundam Card Game"):
        if not any(c["game"] == g for c in all_candidates):
            failed_games.add(g)
    # User supplied tournament page and screenshot confirmed this exact occurrence.
    all_candidates.append(dict(game="Dice Throne",url="https://challonge.com/ybvm9mq6",label="Dice Throne Weekly Play & Learn to Play",text="Dice Throne Weekly Play Learn to Play Raven Forge Games 2026-12-17 19:00"))
    # Store-confirmed Challonge links; only match existing calendar occurrences.
    for day, slug, title in [
        ("2027-01-07", "zxijz7df", "Dice Throne Learn to Play"),
        ("2027-01-14", "51ri4b1c", "Dice Throne Weekly Play & Learn to Play"),
        ("2027-01-21", "asbje70l", "Dice Throne Weekly Play & Learn to Play"),
    ]:
        all_candidates.append(dict(game="Dice Throne", url="https://challonge.com/"+slug,
            label=title, text=f"{title} Raven Forge Games {day} 19:30"))
    for row in rows:
        row["registration_options"] = []
        if not row["registration_url"]:
            urls = {c["url"] for c in all_candidates if matches(row,c)}
            if len(urls)==1:
                row["registration_url"] = urls.pop()
                row["match_status"] = "matched_event"
            elif len(urls)>1:
                row["match_status"] = "ambiguous"
                if row["game_type"] in ("One Piece","Gundam Card Game") and "+" in row["event_name"]:
                    row["registration_options"] = sorted(
                        {c["url"]:dict(url=c["url"],label=c["label"],application_open=c.get("application_open")) for c in all_candidates if c["url"] in urls}.values(),key=lambda x:x["label"])
                    row["match_status"] = "multiple_events"
        if row["registration_url"]:
            c = next((c for c in all_candidates if c["url"] == row["registration_url"]),{})
            row["registration_options"] = [dict(url=row["registration_url"],label=c.get("label","View Event Details"),application_open=c.get("application_open"))]
        old = previous.get(row["calendar_event_id"], {})
        row["registration_verified_at"] = datetime.now(TZ).isoformat() if row["registration_options"] else None
        try:
            cache_fresh = datetime.now(TZ) - datetime.fromisoformat(old.get("registration_verified_at") or "") <= timedelta(hours=24)
        except (ValueError, TypeError):
            cache_fresh = False
        if cache_fresh and row["game_type"] in failed_games and row["match_status"] == "unmatched" and old.get("event_name") == row["event_name"] and old.get("game_type") == row["game_type"]:
            options = old.get("registration_options", [])
            if options and all(direct(o["url"], row["game_type"]) for o in options):
                row["registration_options"] = [dict(o, application_open=None) for o in options]
                row["registration_url"] = old.get("registration_url") if len(options) == 1 and old.get("registration_url") == options[0]["url"] else None
                row["match_status"] = "cached_event" if len(options) == 1 else "multiple_events"
                row["registration_stale"] = True
                row["registration_verified_at"] = old["registration_verified_at"]
        row["button_url"] = row["registration_url"] or row["fallback_url"]
        row["button_label"] = "Register to Play" if len(row["registration_options"]) == 1 and row["registration_options"][0]["application_open"] is True else "View Event Details" if row["registration_url"] else "Find Event" if row["fallback_url"] else None
    rows.sort(key=lambda r:(r["event_date"],r["start_time"] or "",r["event_name"]))
    feed = dict(schema_version=2, generated_at=datetime.now(TZ).isoformat(), timezone=str(TZ),
        store=dict(name="Raven Forge Games",address="132 S. Steele St., Sanford, NC 27330",city="Sanford",state="NC"),
        sources=diagnostics, events=rows)
    out = Path("site/data/raven-forge-events.json")
    out.parent.mkdir(parents=True,exist_ok=True)
    tmp = out.with_suffix(".tmp")
    tmp.write_bytes(orjson.dumps(feed,option=orjson.OPT_INDENT_2))
    tmp.replace(out)
    print(f"Calendar events: {len(rows)}; individual links: {sum(bool(r['registration_url']) for r in rows)}")
    print(diagnostics)

if __name__ == "__main__":
    asyncio.run(build())
