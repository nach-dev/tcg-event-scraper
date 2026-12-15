"""Collect public Wizards store event links and diagnose dynamic event listings."""
import asyncio
import re
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse
from datetime import datetime
from zoneinfo import ZoneInfo

def is_detail(url):
    p=urlparse(url)
    q={k.lower():v for k,v in parse_qs(p.query).items()}
    return p.scheme=="https" and p.hostname=="locator.wizards.com" and bool(re.search(r"/events?/[a-z0-9-]+",p.path,re.I) or q.get("eventid"))

async def scan_wizards(browser,url,classify):
    page=await browser.new_page(locale="en-US",timezone_id="America/New_York")
    found=[]
    tasks=[]
    async def inspect(response):
        try:
            p=urlparse(response.url)
            if not p.hostname or not p.hostname.endswith(".wizards.com"): return
            if "json" not in response.headers.get("content-type","").lower(): return
            data=await response.json()
            def walk(x):
                if isinstance(x,dict):
                    yield x
                    for v in x.values(): yield from walk(v)
                elif isinstance(x,list):
                    for v in x: yield from walk(v)
            rows=list(walk(data))
            print("Wizards JSON:",p.hostname,p.path,response.status,"keys:",sorted({k for r in rows[:30] for k in r})[:100])
            for r in rows:
                d={re.sub(r"[^a-z0-9]","",k.lower()):v for k,v in r.items()}
                store=d.get("storeid") or d.get("locationid") or d.get("organizationid")
                host=d.get("storename") or d.get("locationname") or d.get("organizationname")
                if str(store)!="14156" and "raven forge" not in str(host).lower(): continue
                title=d.get("eventname") or d.get("title") or d.get("name")
                start=d.get("startdatetime") or d.get("startdate") or d.get("starttime")
                if not isinstance(title,str) or not isinstance(start,str): continue
                print("Wizards event record:",title,start,"fields:",list(d))
                g=classify(title+" "+str(d.get("game",""))+" "+str(d.get("format","")))
                if g not in ("Magic: The Gathering","Dungeons & Dragons"): continue
                try:
                    dt=datetime.fromisoformat(start.replace("Z","+00:00"))
                    if dt.tzinfo is None: continue
                    dt=dt.astimezone(ZoneInfo("America/New_York"))
                except ValueError: continue
                for v in r.values():
                    if isinstance(v,str) and is_detail(v):
                        found.append(dict(game=g,url=v,label=title,text=f"{title} Raven Forge Games {dt:%Y-%m-%d} {dt:%H:%M}"))
        except Exception as exc: print("Wizards response inspection:",type(exc).__name__)
    page.on("response",lambda r:tasks.append(asyncio.create_task(inspect(r))))
    try:
        # Preserve the store preview, then query the full public Magic event search.
        base = urlparse(url)
        query = {k:v[0] for k,v in parse_qs(base.query).items()}
        query.pop("storeId", None)
        query.update(searchType="magic-events", unit="mi", sortBy="date")
        seen = set()
        previous_page_ids = None
        for batch in range(0, 25):
            if batch == 0:
                target = url
            else:
                query["page"] = str(batch)
                target = urlunparse(base._replace(query=urlencode(query)))
            await page.goto(target,wait_until="domcontentloaded",timeout=45000)
            await page.wait_for_timeout(3500 if batch else 12000)
            offset = len(found)
            for frame in page.frames:
                try:
                    print("Wizards frame:",urlparse(frame.url).hostname,urlparse(frame.url).path)
                    body=await frame.locator("body").inner_text(timeout=5000)
                    print("Wizards visible text:",body[:4500])
                    if re.search(r"verify you are human|additional security check|access denied",body,re.I):
                        raise RuntimeError("Wizards security challenge")
                    links=await frame.locator("a[href]").evaluate_all("""els=>els.map(a=>{let card=a;for(let i=0;i<6&&card.parentElement;i++){if(/\\bRaven Forge Games\\b/i.test(card.innerText)&&/\\b(?:AM|PM)\\b/i.test(card.innerText)&&card.innerText.length<500)break;card=card.parentElement;}return {url:a.href,text:card.innerText,label:a.innerText};})""")
                    for link in links:
                        if not is_detail(link["url"]): continue
                        print("Wizards detail candidate:",link["url"],repr(link["text"][:900]))
                        if not re.search(r"(?im)^\s*Raven Forge Games\s*$",link["text"]) or len(link["text"])>500: continue
                        if len(re.findall(r"\b\d{1,2}:\d{2}\s*[AP]M\b",link["text"],re.I)) != 1: continue
                        g=classify(link["text"])
                        if g in ("Magic: The Gathering","Dungeons & Dragons"):
                            found.append(dict(game=g,**link))
                    print("Wizards controls:",await frame.locator("button:visible,[role=button]:visible").all_inner_texts())
                except RuntimeError: raise
                except Exception as exc: print("Wizards frame inspection:",type(exc).__name__)
            page_ids = {parse_qs(urlparse(r["url"]).query).get("eventId",[r["url"]])[0] for r in found[offset:]}
            seen.update(page_ids)
            print("Wizards search page:",batch,"store candidates:",len(page_ids),"unique IDs:",len(seen))
            if batch > 0:
                body = await page.locator("body").inner_text(timeout=5000)
                count = re.search(r"Showing\\s+(\\d+)\\s*[-–]\\s*(\\d+)\\s+of\\s+(\\d+)",body,re.I)
                if count and int(count[2]) >= int(count[3]):
                    break
                if page_ids and page_ids == previous_page_ids:
                    print("Wizards repeated page; stopping")
                    break
                previous_page_ids = page_ids
        if tasks: await asyncio.gather(*tasks,return_exceptions=True)
        # Same event may appear in the preview and search with different query strings.
        unique = {}
        for r in found:
            p = urlparse(r["url"])
            event_id = parse_qs(p.query).get("eventId",[p.path])[0]
            unique.setdefault(event_id,r)
        return list(unique.values())
    finally: await page.close()
