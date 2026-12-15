"""Discover Dice Throne links from the Raven Forge Challonge community."""
import re
from urllib.parse import urlparse

COMMUNITY = "https://challonge.com/communities/ravenforgegames"

def is_detail(url):
    p=urlparse(url)
    return p.scheme=="https" and p.hostname in ("challonge.com","www.challonge.com","ravenforgegames.challonge.com") and bool(re.fullmatch(r"/[a-zA-Z0-9_-]+/?",p.path)) and p.path.strip("/") not in {"communities","tournaments","users","login","signup","search","settings","dashboard","about","privacy","terms"}

async def scan_challonge(browser,url):
    page=await browser.new_page(locale="en-US",timezone_id="America/New_York")
    try:
        await page.goto(url,wait_until="domcontentloaded",timeout=45000)
        await page.wait_for_timeout(8000)
        body=await page.locator("body").inner_text(timeout=10000)
        if re.search(r"verify you are human|additional security check|access denied|just a moment",body,re.I):
            raise RuntimeError("Challonge security challenge")
        print("Challonge community text:",body[:3000])
        if "raven forge" not in body.lower() and "ravenforgegames" not in body.lower():
            return []
        links=await page.locator("a[href]").evaluate_all("""els=>els.map(a=>{let card=a;for(let i=0;i<5&&card.parentElement;i++){if(card.innerText.length>70&&card.innerText.length<700)break;card=card.parentElement;}return {url:a.href,text:card.innerText,label:a.innerText};})""")
        found=[]
        for link in links:
            if is_detail(link["url"]) and "dice throne" in link["text"].lower() and len(link["text"])<700:
                print("Challonge candidate:",link["url"],repr(link["text"]))
                found.append(dict(game="Dice Throne",url=link["url"],label=link["label"] or "Dice Throne tournament",text=link["text"]+" Raven Forge Games"))
        return found
    finally: await page.close()
