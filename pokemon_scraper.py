"""Inspect the public Pokemon store locator and collect observed event detail links."""
import asyncio
import httpx
from bs4 import BeautifulSoup
from urllib.parse import urljoin
import re
from urllib.parse import urlparse, parse_qs
from datetime import datetime
from zoneinfo import ZoneInfo

STORE = "f6cba702-09c8-c1d4-cf12-ad908a8096fd"

def is_detail(url):
    p = urlparse(url)
    q = {k.lower():v for k,v in parse_qs(p.query).items()}
    if p.scheme == "https" and p.hostname in ("www.pokemon.com", "pokemon.com") and re.fullmatch(r"/us/pokemon-trainer-club/play-pokemon-tournaments/\d{2}-\d{2}-\d+/?", p.path):
        return True
    return p.scheme == "https" and p.hostname == "events.pokemon.com" and bool(q.get("eventdetailguid") or re.search(r"/eventdetail/[a-z0-9-]+",p.path,re.I))

async def scan_official_pokemon(browser,url):
    page = await browser.new_page(locale="en-US",timezone_id="America/New_York")
    tasks = []
    found = []
    async def inspect(response):
        try:
            p = urlparse(response.url)
            if not p.hostname or not (p.hostname == "pokemon.com" or p.hostname.endswith(".pokemon.com")):
                return
            if "json" not in response.headers.get("content-type","").lower():
                return
            data = await response.json()
            def walk(x):
                if isinstance(x,dict):
                    yield x
                    for v in x.values(): yield from walk(v)
                elif isinstance(x,list):
                    for v in x: yield from walk(v)
            rows = list(walk(data))
            print("Pokemon JSON:",p.hostname,p.path,response.status,"keys:",sorted({k for r in rows[:30] for k in r})[:100])
            for r in rows:
                d = {k.lower():v for k,v in r.items()}
                if STORE not in str(r).lower() and "raven forge" not in str(r).lower(): continue
                print("Pokemon store record fields:",{k:str(v)[:200] for k,v in d.items() if isinstance(v,(str,int)) and re.search(r"event|date|time|location|store|url|name",k) and not re.search(r"email|phone|contact|player|user",k)})
                links = [v for v in r.values() if isinstance(v,str) and is_detail(v)]
                title = next((d[k] for k in ("eventname","eventtitle","title","name") if isinstance(d.get(k),str)),None)
                start = next((d[k] for k in ("startdatetime","eventstartdatetime","startdate","eventdate") if isinstance(d.get(k),str)),None)
                if not title or not start: continue
                try:
                    dt = datetime.fromisoformat(start.replace("Z","+00:00"))
                    if dt.tzinfo is None: continue
                    dt = dt.astimezone(ZoneInfo("America/New_York"))
                except ValueError: continue
                for link in links:
                    found.append(dict(game="Pokémon",url=link,label=title,text=f"{title} Raven Forge Games {dt:%Y-%m-%d} {dt:%H:%M}"))
        except Exception as exc:
            print("Pokemon response inspection:",type(exc).__name__)
    page.on("response",lambda response:tasks.append(asyncio.create_task(inspect(response))))
    try:
        await page.goto(url,wait_until="domcontentloaded",timeout=45000)
        await page.wait_for_timeout(15000)
        for frame in page.frames:
            try:
                print("Pokemon frame:",urlparse(frame.url).hostname,urlparse(frame.url).path)
                print("Pokemon visible text:",(await frame.locator("body").inner_text(timeout=5000))[:3500])
                links = await frame.locator("a[href]").evaluate_all("""els => els.map(a => {
                    let card=a;
                    for(let i=0;i<6 && card.parentElement;i++){
                        if(card.innerText.length>80 && card.innerText.length<800) break;
                        card=card.parentElement;
                    }
                    return {url:a.href,text:card.innerText,label:a.innerText};
                })""")
                for link in links:
                    if is_detail(link["url"]) and len(link["text"])<900 and "raven forge" in link["text"].lower():
                        print("Pokemon detail candidate:",link["url"],repr(link["text"]))
                        found.append(dict(game="Pokémon",url=link["url"],label=link["label"],text=link["text"]+" Raven Forge Games"))
                print("Pokemon controls:",await frame.locator("button:visible, [role=button]:visible").all_inner_texts())
            except Exception as exc:
                print("Pokemon frame inspection:",type(exc).__name__)
        if tasks: await asyncio.gather(*tasks,return_exceptions=True)
        return list({(r["url"],r["text"]):r for r in found}.values())
    finally:
        await page.close()

LOST_ZONE = "https://lostzoneleague.com/stores/raven-forge-games-sanford-nc"

async def scan_lost_zone():
    found = []
    async with httpx.AsyncClient(timeout=20, follow_redirects=True) as client:
        r = await client.get(LOST_ZONE)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")
        heading = soup.find("h1")
        if not heading or "raven forge games" not in heading.get_text(" ", strip=True).lower():
            return []
        links = sorted({urljoin(LOST_ZONE, a["href"]) for a in soup.select("a[href]")
                        if re.fullmatch(r"/local/event/\d+/?", a["href"])})
        for link in links[:30]:
            try:
                await asyncio.sleep(1)
                detail = await client.get(link)
                detail.raise_for_status()
                doc = BeautifulSoup(detail.text, "html.parser")
                h = doc.find("h1")
                title = h.get_text(" ", strip=True) if h else ""
                if "raven forge games" not in title.lower():
                    continue
                body = " ".join(doc.stripped_strings)
                if "132 S Steele St" not in body or "Sanford" not in body:
                    continue
                m = re.search(r"\b(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),\s+([A-Za-z]+ \d{1,2}, \d{4})\s+at\s+(\d{1,2}:\d{2}\s*[AP]M)", body, re.I)
                if not m:
                    continue
                dt = datetime.strptime(m.group(1)+" "+m.group(2).upper(), "%B %d, %Y %I:%M %p")
                if dt.date() < datetime.now(ZoneInfo("America/New_York")).date():
                    continue
                urls = {a["href"] for a in doc.select("a[href]") if is_detail(a["href"]) and "event page" in a.get_text(" ", strip=True).lower()}
                if len(urls) == 1:
                    official = urls.pop()
                    found.append(dict(game="Pokémon", url=official, label=title,
                                      text=f"{title} Raven Forge Games {dt:%Y-%m-%d} {dt:%H:%M}", source="Lost Zone League"))
                    print("Pokemon alternative candidate:", title, dt.isoformat(), official)
            except Exception as exc:
                print("Pokemon alternative detail:", type(exc).__name__)
    return found

async def scan_pokemon(browser, url):
    results = await asyncio.gather(scan_official_pokemon(browser, url), scan_lost_zone(), return_exceptions=True)
    found = []
    for result in results:
        if isinstance(result, Exception):
            print("Pokemon source error:", type(result).__name__)
        else:
            found.extend(result)
    return list({(r["url"], r["text"]): r for r in found}.values())
