import os
import httpx

def main():
    key = os.environ.get("CHALLONGE_API_KEY")
    if not key:
        print("Challonge API secret missing")
        return
    headers = {"Authorization-Type": "v1", "Authorization": key,
               "Accept": "application/json", "Content-Type": "application/vnd.api+json"}
    tests = [
        ("Account authentication", "tournaments.json", {"per_page": 1}),
        ("Known tournament", "tournaments/ybvm9mq6.json", {}),
        ("Community list", "tournaments.json", {"community_id": "ravenforgegames", "per_page": 25}),
        ("Community known tournament", "tournaments/ybvm9mq6.json", {"community_id": "ravenforgegames"}),
    ]
    with httpx.Client(base_url="https://api.challonge.com/v2.1/", headers=headers,
                      timeout=20, follow_redirects=False) as client:
        for label, path, params in tests:
            try:
                r = client.get(path, params=params)
                print("v2.1", label, "HTTP", r.status_code)
                if r.status_code == 429:
                    break
                payload = r.json()
                if r.status_code != 200:
                    print(label, "error details", str(payload.get("errors", payload.get("error", ""))).replace(key, "[REDACTED]")[:400])
                    continue
                data = payload.get("data", [])
                rows = data if isinstance(data, list) else [data]
                print(label, "records", len(rows))
                if label != "Account authentication":
                    for row in rows:
                        a = row.get("attributes", {})
                        print(str({"id": row.get("id"), **{k: a.get(k) for k in ("name", "url", "starts_at", "game_name", "state")}}).replace(key, "[REDACTED]"))
            except Exception as exc:
                print(label, "error", type(exc).__name__)

if __name__ == "__main__":
    main()
