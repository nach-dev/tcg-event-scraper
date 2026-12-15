"""Collect public Wizards store event links and diagnose dynamic event listings."""
import asyncio
import re
from urllib.parse import urlparse, parse_qs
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
        await page.goto(url,wait_until="domcontentloaded",timeout=45000)
        await page.wait_for_timeout(12000)
        # Collect each visible batch; scroll nested event lists as well as the page.
        seen = set()
        idle = 0
        for batch in range(18):
            before = len(seen)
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
                        if "raven forge" not in link["text"].lower() or len(link["text"])>500: continue
                        if len(re.findall(r"\b\d{1,2}:\d{2}\s*[AP]M\b",link["text"],re.I)) != 1: continue
                        g=classify(link["text"])
                        if g in ("Magic: The Gathering","Dungeons & Dragons"):
                            found.append(dict(game=g,**link))
                    print("Wizards controls:",await frame.locator("button:visible,[role=button]:visible").all_inner_texts())
                except RuntimeError: raise
                except Exception as exc: print("Wizards frame inspection:",type(exc).__name__)
            seen.update(r["url"] for r in found)
            idle = idle + 1 if len(seen) == before else 0
            print("Wizards batch:", batch, "unique candidates:", len(seen))
            if idle >= 3:
                break
            for frame in page.frames:
                try:
                    await frame.evaluate("""() => {
                        for (const e of document.querySelectorAll('*')) {
                            if (e.scrollHeight > e.clientHeight + 30 && e.clientHeight > 80 &&
                                /auto|scroll/.test(getComputedStyle(e).overflowY)) {
                                e.scrollTop += Math.max(200, e.clientHeight * 0.85);
                            }
                        }
                        window.scrollBy(0, Math.max(300, innerHeight * 0.85));
                    }""")
                    more = frame.get_by_role("button", name=re.compile(r"^(load more|show more events|next page)$", re.I))
                    if await more.count() == 1 and await more.is_visible() and await more.is_enabled():
                        await more.click(timeout=3000)
                except Exception as exc:
                    print("Wizards pagination:", type(exc).__name__)
            await page.wait_for_timeout(1800)
        if tasks: await asyncio.gather(*tasks,return_exceptions=True)
        return list({(r["url"],r["text"]):r for r in found}.values())
    finally: await page.close()
