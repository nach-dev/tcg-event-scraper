"""Extract public Bandai event records from browser responses, without login."""
import asyncio
import re
from datetime import datetime
from urllib.parse import urlparse, urlencode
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
        eid = pick("eventid", "eventdetailid", "tournamentid", "id")
        title = pick("eventname", "eventtitle", "tournamentname", "eventseriestitle", "title", "name")
        org = pick("organizerid", "organizationid", "organizer")
        host = pick("organizername", "storename", "organizationname")
        if isinstance(org, dict):
            nested = flatten(org)
            host = host or nested.get("name")
            org = nested.get("id") or nested.get("organizerid")
        if str(org) != "1744" and "raven forge" not in str(host).lower():
            continue
        if pick("iscanceled") in (True, 1, "1", "true"):
            continue
        if not eid or not re.fullmatch(r"\d+", str(eid)) or not isinstance(title,str):
            continue
        label = str(pick("gamename","gametitle","game","titleName".lower()) or "") + " " + title
        if "gundam" in label.lower() or str(pick("gametitleid")) == "16":
            game = "Gundam Card Game"
        elif "one piece" in label.lower() or str(pick("gametitleid")) == "4":
            game = "One Piece"
        else:
            continue
        start = pick("startdatetime","eventstartdatetime","startdate","eventstartdate","startat","eventstartat","starttime")
        if not isinstance(start,str):
            continue
        try:
            dt = datetime.fromisoformat(start.replace("Z","+00:00"))
            if "T" not in start and " " not in start:
                continue
            if dt.tzinfo is None:
                zone = pick("timezone")
                if not isinstance(zone,str):
                    continue
                try:
                    dt = dt.replace(tzinfo=ZoneInfo(zone))
                except Exception:
                    print("Bandai unrecognized event timezone:",zone)
                    continue
            dt = dt.astimezone(ZoneInfo("America/New_York"))
        except ValueError:
            continue
        result.append(dict(game=game,url="https://www.bandai-tcg-plus.com/event/"+str(eid),
            text=f"{title} Raven Forge Games {dt:%Y-%m-%d} {dt:%H:%M} {dt:%I:%M %p}",label=title,application_open=pick("applicationopen") if isinstance(pick("applicationopen"),bool) else None))
    return result

async def scan_bandai(browser,url):
    params = {"applicationOpenFlg":"false","countryCode[]":"US","favorite":"false","infinite":"false","offset":"0","organizerId":"1744","organizerName":"Raven Forge Games","startDate":datetime.now(ZoneInfo("America/New_York")).date().isoformat()}
    url = "https://www.bandai-tcg-plus.com/event?" + urlencode(params)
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
            if p.path == "/api/user/event/list" and response.status == 400:
                print("Bandai search validation:",str(data.get("validations",{}))[:2000] if isinstance(data,dict) else "unexpected response")
            rows = extract(data)
            found.extend(rows)
            if p.path == "/api/user/event/list" and response.status == 200:
                for item in records(data):
                    if str(item.get("organizer_id")) == "1744":
                        print("Bandai Raven Forge record:", {k:item.get(k) for k in ("id","event_series_title","game_title_id","start_datetime","timezone")})
            keys = sorted({k for r in list(records(data))[:30] for k in r.keys()})[:80]
            print("Bandai response",p.hostname,p.path,response.status,"keys:",keys,"matches:",len(rows))
        except Exception as exc:
            print("Bandai response inspection:",type(exc).__name__)
    page.on("response",lambda response:tasks.append(asyncio.create_task(inspect(response))))
    try:
        await page.goto(url,wait_until="domcontentloaded",timeout=45000)
        await page.wait_for_timeout(15000)
        # Isolate each game in its own browser session.
        for title in ("ONE PIECE CARD GAME (English)", "GUNDAM CARD GAME (English)", "ONE PIECE CARD GAME (English)", "GUNDAM CARD GAME (English)"):
            expected = "One Piece" if title.startswith("ONE PIECE") else "Gundam Card Game"
            if any(r["game"] == expected for r in found):
                continue
            session = await browser.new_page(locale="en-US",timezone_id="America/New_York")
            session.on("response",lambda response:tasks.append(asyncio.create_task(inspect(response))))
            try:
                await session.goto(url,wait_until="domcontentloaded",timeout=45000)
                await session.locator("select").first.wait_for(timeout=20000)
                reject = session.get_by_role("button",name="I am under 16, or reject all cookies",exact=True)
                if await reject.count() and await reject.first.is_visible():
                    try:
                        await reject.first.click(timeout=5000)
                    except Exception as exc:
                        print("Bandai cookie control:",str(exc)[:700])
                for label in ("English","United States of America",title):
                    try:
                        # Wait for an enabled option; country changes can rebuild game options.
                        await session.wait_for_function("""label => Array.from(document.querySelectorAll('select')).some(s => !s.disabled && Array.from(s.options).some(o => o.text.trim()===label && !o.disabled))""",arg=label,timeout=15000)
                        selects = session.locator("select")
                        for i in range(await selects.count()):
                            sel = selects.nth(i)
                            options = await sel.locator("option").all_text_contents()
                            if label in [o.strip() for o in options] and await sel.is_enabled():
                                await sel.select_option(label=label,timeout=10000)
                                print("Bandai selected:",label,"value:",await sel.input_value())
                                break
                        await session.wait_for_timeout(1500)
                    except Exception as exc:
                        print("Bandai option failed:",label,str(exc)[:1200])
                print("Bandai remaining inputs:",await session.locator("input:visible").evaluate_all("""els => els.map(e=>({type:e.type,checked:e.checked,required:e.required,label:e.labels ? Array.from(e.labels).map(l=>l.innerText).join(" ") : ""}))"""))
                # Operator explicitly authorized the setup acknowledgment.
                consent = session.get_by_role("checkbox",name=re.compile(r"I accept Privacy Policy and Terms of Service",re.I))
                if await consent.count() == 1:
                    try:
                        await consent.check(timeout=4000)
                    except Exception:
                        # Custom-styled inputs may be covered by their visible label.
                        label = session.locator("label").filter(has_text=re.compile(r"I accept Privacy Policy and Terms of Service",re.I))
                        if await label.count() == 1 and not await consent.is_checked():
                            await label.click(timeout=8000)
                    if not await consent.is_checked():
                        raise RuntimeError("Bandai setup acknowledgment not checked")
                    print("Bandai setup acknowledgment checked:",await consent.is_checked())
                else:
                    print("Bandai acknowledgment control not uniquely identified")
                submit = session.get_by_role("button",name="Selection",exact=True)
                try:
                    await submit.first.click(timeout=15000)
                    await session.wait_for_timeout(6000)
                    print("Bandai selection submitted:",title,"path:",urlparse(session.url).path)
                    await session.goto(url,wait_until="domcontentloaded",timeout=45000)
                    await session.wait_for_timeout(4000)
                    for label in ("United States of America", "North Carolina"):
                        for sel in await session.locator("select:visible").all():
                            if label in [o.strip() for o in await sel.locator("option").all_text_contents()] and await sel.is_enabled():
                                await sel.select_option(label=label,timeout=10000)
                                print("Bandai search filter:",label)
                                await session.wait_for_timeout(1000)
                                break
                    search = session.get_by_role("button",name="Search",exact=True)
                    if await search.count() == 1:
                        await search.click(timeout=10000)
                        print("Bandai search submitted")
                    await session.wait_for_timeout(12000)
                except Exception as exc:
                    print("Bandai submit failed:",title,str(exc)[:1500])
                print("Bandai visible controls after selection:",await session.locator("button:visible, select:visible").all_inner_texts())
                print("Bandai page excerpt:",(await session.locator("body").inner_text())[:2500])
                if tasks:
                    await asyncio.gather(*tasks,return_exceptions=True)
            except Exception as exc:
                print("Bandai game session error:",title,type(exc).__name__,str(exc)[:500])
            finally:
                await session.close()
        print("Bandai page title:",await page.title())
        print("Bandai controls:",await page.locator("button, select").all_inner_texts())
        if tasks:
            await asyncio.gather(*tasks,return_exceptions=True)
        return list({r["url"]:r for r in found}.values())
    finally:
        await page.close()
