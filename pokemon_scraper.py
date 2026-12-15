"""Inspect the public Pokemon store locator and collect observed event detail links."""
import asyncio
import re
from urllib.parse import urlparse, parse_qs
from datetime import datetime
from zoneinfo import ZoneInfo

STORE = "f6cba702-09c8-c1d4-cf12-ad908a8096fd"

def is_detail(url):
    p = urlparse(url)
    q = {k.lower():v for k,v in parse_qs(p.query).items()}
    return p.scheme == "https" and p.hostname == "events.pokemon.com" and bool(q.get("eventdetailguid") or re.search(r"/eventdetail/[a-z0-9-]+",p.path,re.I))

async def scan_pokemon(browser,url):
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
                    if is_detail(link["url"]) and len(link["text"])<900:
                        print("Pokemon detail candidate:",link["url"],repr(link["text"]))
                        found.append(dict(game="Pokémon",url=link["url"],label=link["label"],text=link["text"]+" Raven Forge Games"))
                print("Pokemon controls:",await frame.locator("button:visible, [role=button]:visible").all_inner_texts())
            except Exception as exc:
                print("Pokemon frame inspection:",type(exc).__name__)
        if tasks: await asyncio.gather(*tasks,return_exceptions=True)
        return list({(r["url"],r["text"]):r for r in found}.values())
    finally:
        await page.close()
