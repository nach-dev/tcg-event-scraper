"""Extract public Bandai event records from browser responses, without login."""
import asyncio
import re
from datetime import datetime
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

def records(obj):
    if isinstance(obj, dict):
        yield obj
        for v in obj.values():
            yield from records(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from records(v)

def flatten(obj):
    return {re.sub(r"[^a-z0-9]", "", k.lower()):v for k,v in obj.items()}

def extract(payload):
    result = []
    for raw in records(payload):
        d = flatten(raw)
        def pick(*keys):
            return next((d[k] for k in keys if k in d and d[k] is not None), None)
        eid = pick("eventid", "eventdetailid", "tournamentid")
        title = pick("eventname", "eventtitle", "tournamentname", "title", "name")
        org = pick("organizerid", "organizationid", "organizer")
        host = pick("organizername", "storename", "organizationname")
        if isinstance(org, dict):
            nested = flatten(org)
            host = host or nested.get("name")
            org = nested.get("id") or nested.get("organizerid")
        if str(org) != "1744" and "raven forge" not in str(host).lower():
            continue
        if not eid or not re.fullmatch(r"\d+", str(eid)) or not isinstance(title,str):
            continue
        label = str(pick("gamename","gametitle","game","titleName".lower()) or "") + " " + title
        if "gundam" in label.lower():
            game = "Gundam Card Game"
        elif "one piece" in label.lower():
            game = "One Piece"
        else:
            continue
        start = pick("startdatetime","eventstartdatetime","startdate","eventstartdate","startat","eventstartat","starttime")
        if not isinstance(start,str):
            continue
        try:
            dt = datetime.fromisoformat(start.replace("Z","+00:00"))
            if dt.tzinfo is None or "T" not in start and " " not in start:
                continue
            dt = dt.astimezone(ZoneInfo("America/New_York"))
        except ValueError:
            continue
        result.append(dict(game=game,url="https://www.bandai-tcg-plus.com/event/"+str(eid),
            text=f"{title} Raven Forge Games {dt:%Y-%m-%d} {dt:%H:%M} {dt:%I:%M %p}",label=title))
    return result

async def scan_bandai(browser,url):
    page = await browser.new_page(locale="en-US",timezone_id="America/New_York")
    tasks = []
    found = []
    async def inspect(response):
        try:
            p = urlparse(response.url)
            if not p.hostname or not (p.hostname == "bandai-tcg-plus.com" or p.hostname.endswith(".bandai-tcg-plus.com")):
                return
            if "json" not in response.headers.get("content-type","").lower():
                return
            data = await response.json()
            rows = extract(data)
            found.extend(rows)
            keys = sorted({k for r in list(records(data))[:30] for k in r.keys()})[:80]
            print("Bandai response",p.hostname,p.path,response.status,"keys:",keys,"matches:",len(rows))
        except Exception as exc:
            print("Bandai response inspection:",type(exc).__name__)
    page.on("response",lambda response:tasks.append(asyncio.create_task(inspect(response))))
    try:
        await page.goto(url,wait_until="domcontentloaded",timeout=45000)
        await page.wait_for_timeout(15000)
        # The initial page is a language/country/game selection gate.
        for title in ("ONE PIECE CARD GAME (English)", "GUNDAM CARD GAME (English)"):
            await page.goto(url,wait_until="domcontentloaded",timeout=45000)
            await page.wait_for_timeout(4000)
            try:
                reject = page.get_by_role("button",name="I am under 16, or reject all cookies",exact=True)
                if await reject.count() and await reject.first.is_visible():
                    await reject.first.click(timeout=3000)
                selects = page.locator("select")
                for label in ("English","United States of America",title):
                    for i in range(await selects.count()):
                        sel = selects.nth(i)
                        options = await sel.locator("option").all_text_contents()
                        if label in [o.strip() for o in options] and await sel.is_visible():
                            await sel.select_option(label=label)
                            break
                submit = page.get_by_role("button",name="Selection",exact=True)
                if await submit.count() and await submit.first.is_visible():
                    await submit.first.click(timeout=5000)
                await page.wait_for_timeout(10000)
                print("Bandai selected game:",title,"page path:",urlparse(page.url).path)
            except Exception as exc:
                print("Bandai selection error:",title,type(exc).__name__)
        print("Bandai page title:",await page.title())
        print("Bandai controls:",await page.locator("button, select").all_inner_texts())
        if tasks:
            await asyncio.gather(*tasks,return_exceptions=True)
        return list({r["url"]:r for r in found}.values())
    finally:
        await page.close()
