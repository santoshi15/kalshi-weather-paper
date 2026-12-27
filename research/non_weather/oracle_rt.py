#!/usr/bin/env python3
"""
Free Rotten Tomatoes Live Oracle + Beta-Binomial Convergence Fair-Value Engine.
Scrapes rottentomatoes.com directly (zero paid APIs), extracts exact Tomatometer
(likedCount, notLikedCount, reviewCount, scorePercent), and computes Beta-Binomial
settlement probabilities against live Kalshi KXRT orderbooks.
"""
import json, math, re, sys, time, datetime as dt
import urllib.request, urllib.error, urllib.parse

KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

def http_get(url, tries=3):
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": UA,
                "Accept-Language": "en-US,en;q=0.9",
            })
            with urllib.request.urlopen(req, timeout=20) as r:
                return r.status, r.read().decode("utf-8", "ignore")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return 404, ""
            if e.code == 429:
                time.sleep(1.5 * (i + 1))
                continue
            if i == tries - 1:
                return e.code, ""
            time.sleep(1.0)
        except Exception:
            if i == tries - 1:
                return 0, ""
            time.sleep(1.0)
    return 0, ""

def slugify(title):
    s = title.lower().strip()
    s = re.sub(r"\s+rotten tomatoes score\??$", "", s, flags=re.I)
    s = re.sub(r"['’]", "", s)
    s = re.sub(r"[^a-z0-9]+", "_", s).strip("_")
    return s

def parse_rt_html(html):
    # Extract criticsScore JSON block embedded in RT page
    m = re.search(r'"criticsScore"\s*:\s*\{([^}]+)\}', html)
    if not m:
        return None
    try:
        cs = json.loads("{" + m.group(1) + "}")
    except Exception:
        return None
    liked = cs.get("likedCount")
    not_liked = cs.get("notLikedCount")
    rev_cnt = cs.get("reviewCount") or cs.get("ratingCount")
    score_str = cs.get("scorePercent") or cs.get("score")
    score = None
    if score_str is not None:
        ms = re.search(r"(\d+)", str(score_str))
        if ms:
            score = int(ms.group(1))
    if rev_cnt is None and liked is not None and not_liked is not None:
        rev_cnt = int(liked) + int(not_liked)
    return {
        "score_pct": score,
        "liked": int(liked) if liked is not None else None,
        "not_liked": int(not_liked) if not_liked is not None else None,
        "review_count": int(rev_cnt) if rev_cnt is not None else 0,
        "certified": bool(cs.get("certified")),
        "avg_rating": cs.get("averageRating"),
    }

def fetch_rt_movie(movie_title):
    """Find and scrape a movie's live Rotten Tomatoes Tomatometer + review count."""
    clean_title = re.sub(r"\s+Rotten Tomatoes score\??$", "", movie_title, flags=re.I).strip()
    # Try direct slug first (and year-suffixed slug)
    slug = slugify(clean_title)
    candidates = [
        f"https://www.rottentomatoes.com/m/{slug}_2026",
        f"https://www.rottentomatoes.com/m/{slug}_2027",
        f"https://www.rottentomatoes.com/m/{slug}",
        f"https://www.rottentomatoes.com/m/{slug}_2025",
    ]
    for url in candidates:
        st, html = http_get(url)
        if st == 200 and html:
            parsed = parse_rt_html(html)
            if parsed is not None:
                parsed["url"] = url
                parsed["movie"] = clean_title
                return parsed

    # Fallback: RT search page
    q = urllib.parse.urlencode({"search": clean_title})
    st, shtml = http_get(f"https://www.rottentomatoes.com/search?{q}")
    if st == 200 and shtml:
        links = re.findall(r'href="(https://www\.rottentomatoes\.com/m/[a-z0-9_]+)"', shtml)
        seen = set()
        for url in links:
            if url in seen:
                continue
            seen.add(url)
            st2, html2 = http_get(url)
            if st2 == 200 and html2:
                parsed = parse_rt_html(html2)
                if parsed is not None:
                    parsed["url"] = url
                    parsed["movie"] = clean_title
                    return parsed
            if len(seen) >= 3:
                break
    return {"movie": clean_title, "error": "not_found", "review_count": 0, "score_pct": None}

def log_comb(n, k):
    return math.lgamma(n + 1) - math.lgamma(k + 1) - math.lgamma(n - k + 1)

def log_beta(a, b):
    return math.lgamma(a) + math.lgamma(b) - math.lgamma(a + b)

def beta_binomial_prob_above(liked, total, strike, remaining_reviews_grid=None, prior_a=1.5, prior_b=1.5, drift_pp=0.0):
    """
    Exact Beta-Binomial probability that final rounded Tomatometer > strike.
    Integrates over a grid of plausible remaining reviews M before Mon 10 AM ET.
    drift_pp: optional conservative shift in percentage points (e.g. -1.0 for late-critic drift).
    """
    if total <= 0:
        return 0.5
    if remaining_reviews_grid is None:
        # Default mixture for ~24-48h before Mon 10am ET
        remaining_reviews_grid = [
            (max(3, int(round(total * 0.05))), 0.25),
            (max(6, int(round(total * 0.12))), 0.50),
            (max(12, int(round(total * 0.25))), 0.25),
        ]
    # Apply optional conservative drift to posterior mean of future reviews
    p_hat = max(0.01, min(0.99, (liked / total) + drift_pp / 100.0))
    # Keep effective concentration proportional to total reviews (with mild overdispersion factor 0.65)
    eff_n = max(4.0, total * 0.65)
    a = p_hat * eff_n + prior_a
    b = (1.0 - p_hat) * eff_n + prior_b

    prob_yes = 0.0
    total_w = sum(w for _, w in remaining_reviews_grid)
    for M, w in remaining_reviews_grid:
        if M == 0:
            final_score = int(math.floor(100.0 * liked / total + 0.5))
            prob_yes += (w / total_w) * (1.0 if final_score > strike else 0.0)
            continue
        lb_ab = log_beta(a, b)
        p_m = 0.0
        for x in range(M + 1):
            final_score = int(math.floor(100.0 * (liked + x) / (total + M) + 0.5))
            if final_score > strike:
                lp = log_comb(M, x) + log_beta(x + a, M - x + b) - lb_ab
                p_m += math.exp(lp)
        prob_yes += (w / total_w) * p_m
    return round(prob_yes, 4)

def scan_live_kxrt():
    st, body = http_get(f"{KALSHI_BASE}/markets?series_ticker=KXRT&status=open&limit=200")
    if st != 200:
        print("Failed to fetch open KXRT markets:", st)
        return
    mkts = json.loads(body).get("markets") or []
    now_ts = time.time()
    by_ev = {}
    for m in mkts:
        ct = dt.datetime.fromisoformat(m["close_time"].replace("Z", "+00:00")).timestamp()
        hrs_left = (ct - now_ts) / 3600.0
        ev = m["event_ticker"]
        by_ev.setdefault(ev, {"title": m["title"], "close_time": m["close_time"], "hrs_left": hrs_left, "markets": []})
        by_ev[ev]["markets"].append(m)

    # Sort by soonest close_time
    results = []
    for ev, info in sorted(by_ev.items(), key=lambda x: x[1]["hrs_left"]):
        if info["hrs_left"] > 120:  # Focus on movies closing within 5 days
            continue
        rt = fetch_rt_movie(info["title"])
        print(f"\n=== {ev} | {info['title']} | closes in {info['hrs_left']:.1f}h ({info['close_time']}) ===")
        print(f"  RT Oracle: score={rt.get('score_pct')}% ({rt.get('liked')}/{rt.get('review_count')} reviews, certified={rt.get('certified')}) | url={rt.get('url')}")
        if rt.get("review_count", 0) > 0 and rt.get("liked") is not None:
            # Remaining review schedule scaled by hours left
            h = max(1.0, info["hrs_left"])
            scale = min(1.0, h / 48.0)
            grid = [
                (max(2, int(round(rt["review_count"] * 0.04 * scale))), 0.25),
                (max(5, int(round(rt["review_count"] * 0.10 * scale))), 0.50),
                (max(10, int(round(rt["review_count"] * 0.22 * scale))), 0.25),
            ]
            for m in sorted(info["markets"], key=lambda x: float(x.get("floor_strike") or 0)):
                k = float(m.get("floor_strike") or 0)
                yb = float(m.get("yes_bid_dollars") or 0)
                ya = float(m.get("yes_ask_dollars") or 1)
                vol = float(m.get("volume_fp") or 0)
                p_fair = beta_binomial_prob_above(rt["liked"], rt["review_count"], k, remaining_reviews_grid=grid, drift_pp=0.0)
                p_cons = beta_binomial_prob_above(rt["liked"], rt["review_count"], k, remaining_reviews_grid=grid, drift_pp=-1.5)
                mid = (yb + ya) / 2.0
                edge_yes_mkr = p_fair - yb
                edge_no_mkr = (1.0 - p_fair) - (1.0 - ya)
                flag = ""
                if rt["review_count"] >= 60:
                    if p_cons - ya >= 0.03:
                        flag = f" <-- TAKER YES EDGE (+{100*(p_cons-ya):.1f}%)"
                    elif (1 - p_fair) - (1 - yb) >= 0.03:
                        flag = f" <-- TAKER NO EDGE (+{100*((1-p_fair)-(1-yb)):.1f}%)"
                    elif abs(p_fair - mid) >= 0.04:
                        flag = f" <-- MAKER EDGE ({100*(p_fair-mid):+.1f}%)"
                print(f"    {m['ticker']:18s} Above {k:4.0f} | Bid/Ask={yb*100:4.1f}/{ya*100:4.1f}c | Vol={vol:8.0f} | Fair={p_fair*100:5.1f}% (Cons={p_cons*100:5.1f}%){flag}")
        results.append({"event": ev, "title": info["title"], "hrs_left": round(info["hrs_left"], 1), "rt": rt})
    return results

if __name__ == "__main__":
    scan_live_kxrt()
