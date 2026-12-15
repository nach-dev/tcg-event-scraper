import os
import httpx

def main():
    key=os.environ.get("CHALLONGE_API_KEY")
    if not key:
        print("Challonge API secret missing")
        return
    with httpx.Client(timeout=20,follow_redirects=False) as client:
        for label,path,params in [
            ("Known tournament","tournaments/ybvm9mq6.json",{}),
            ("Community list","tournaments.json",{"subdomain":"ravenforgegames"}),
        ]:
            try:
                r=client.get("https://api.challonge.com/v1/"+path,params={**params,"api_key":key})
                print(label,"HTTP",r.status_code)
                if r.status_code!=200: continue
                data=r.json()
                rows=data if isinstance(data,list) else [data]
                print(label,"records",len(rows))
                for row in rows[:30]:
                    t=row.get("tournament",{})
                    print({k:t.get(k) for k in ("name","start_at","full_challonge_url","subdomain","state")})
            except Exception as exc:
                print(label,"error",type(exc).__name__)
if __name__=="__main__":
    main()
