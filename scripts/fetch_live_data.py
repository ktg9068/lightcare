#!/usr/bin/env python3
"""Fetch live AirKorea (동춘 측정소) + KMA lightning data for LightCare.

- Reads the public-data portal key from the DATA_GO_KR_API_KEY environment
  variable only. The key is never printed, logged, or written to a file.
- Zero third-party dependencies (Python 3 standard library only).
- Writes data/live.json next to the repository root.
- Each source (AirKorea dust / KMA lightning) is fetched independently. If one
  side fails after retries, the previous valid block from data/live.json is
  kept (marked stale=true) while the other side refreshes normally; the result
  records status="partial" and warnings=[...] and still exits 0 so the workflow
  commits the good half. Exit code 1 only when both sources fail, or when a
  failed side has no valid cached block to preserve.
"""

import datetime
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
OUT_PATH = os.path.join(REPO_ROOT, "data", "live.json")

# Public monitoring station reference (Dongchun station area, Yeonsu-gu, Incheon).
# Deliberately NOT the user's home address / exact home coordinates.
STATION_NAME = "동춘"
STATION_LABEL = "인천 연수구(동춘 권역)"
STATION_LAT = 37.4105
STATION_LON = 126.6780

AIR_URL = "https://apis.data.go.kr/B552584/ArpltnInforInqireSvc/getMsrstnAcctoRltmMesureDnsty"
LGT_URL = "https://apis.data.go.kr/1360000/LgtInfoService/getLgt"

GRADE_TEXT = {1: "좋음", 2: "보통", 3: "나쁨", 4: "매우나쁨"}
GRADE_KEY = {1: "good", 2: "moderate", 3: "bad", 4: "verybad"}

HTTP_TIMEOUT = 28
HTTP_RETRIES = 4
# Exponential backoff between retries: base * 2**attempt, capped at RETRY_MAX_SEC.
RETRY_BASE_SEC = 1.5
RETRY_MAX_SEC = 20.0
# Soft time budget for one whole data section (dust or lightning), including retries.
SECTION_BUDGET_SEC = 180.0


# ---------------------------------------------------------------------------
# Key-safe helpers
# ---------------------------------------------------------------------------
def _mask(text):
    """Remove any accidental key occurrence from a string before printing."""
    key = os.environ.get("DATA_GO_KR_API_KEY", "")
    s = str(text)
    if key:
        s = s.replace(key, "[REDACTED]")
        enc = urllib.parse.quote(key, safe="")
        if enc and enc != key:
            s = s.replace(enc, "[REDACTED]")
    return s


def log(msg):
    sys.stdout.write("[fetch_live_data] " + _mask(msg) + "\n")
    sys.stdout.flush()


def warn(msg):
    sys.stderr.write("[fetch_live_data] " + _mask(msg) + "\n")
    sys.stderr.flush()


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
def http_get_json(url, params, timeout=HTTP_TIMEOUT, retries=HTTP_RETRIES, deadline=None):
    query = urllib.parse.urlencode(params, safe="")
    full = url + "?" + query
    last_exc = None
    attempts = max(1, retries + 1)
    for attempt in range(attempts):
        eff_timeout = timeout
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0.05:
                last_exc = last_exc or "time budget exhausted"
                break
            eff_timeout = max(1.0, min(timeout, remaining))
        non_retryable = False
        try:
            req = urllib.request.Request(
                full,
                headers={"User-Agent": "lightcare-live-fetch/1.0", "Accept": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=eff_timeout) as resp:
                raw = resp.read().decode("utf-8", "replace")
            return json.loads(raw)
        except urllib.error.HTTPError as e:
            last_exc = "HTTP %s" % e.code
            # Bad key / bad parameter: retrying will not help.
            if 400 <= e.code < 500 and e.code != 429:
                non_retryable = True
        except Exception as e:  # timeout, DNS, connection reset, JSON decode, etc.
            last_exc = "%s: %s" % (type(e).__name__, str(e)[:160])
        if non_retryable or attempt >= attempts - 1:
            break
        delay = min(RETRY_MAX_SEC, RETRY_BASE_SEC * (2 ** attempt))
        if deadline is not None:
            remain = deadline - time.monotonic()
            if remain <= 0.2:
                break
            delay = min(delay, max(0.0, remain - 0.1))
        log("retry %d/%d in %.1fs (%s)" % (attempt + 1, retries, delay, last_exc))
        time.sleep(delay)
    raise RuntimeError("request failed (%s)" % _mask(last_exc))


def clean_number(v):
    if v is None:
        return None
    s = str(v).strip()
    if s in ("", "-", "--", "null", "None", "N/A"):
        return None
    try:
        f = float(s)
    except ValueError:
        return None
    if math.isnan(f) or math.isinf(f):
        return None
    return f


def clean_int(v):
    f = clean_number(v)
    return None if f is None else int(round(f))


def clean_text(v):
    if v is None:
        return "-"
    s = str(v).strip()
    if s in ("", "null", "None"):
        return "-"
    return s


def grade_from_values(pm10, pm25):
    g10 = None
    g25 = None
    if pm10 is not None:
        g10 = 1 if pm10 <= 30 else 2 if pm10 <= 80 else 3 if pm10 <= 150 else 4
    if pm25 is not None:
        g25 = 1 if pm25 <= 15 else 2 if pm25 <= 35 else 3 if pm25 <= 75 else 4
    vals = [g for g in (g10, g25) if g is not None]
    return max(vals) if vals else None


# ---------------------------------------------------------------------------
# AirKorea dust
# ---------------------------------------------------------------------------
def parse_air_item(it):
    dt = clean_text(it.get("dataTime"))
    if dt == "-":
        return None
    rec = {
        "dataTime": dt,
        "pm10": clean_int(it.get("pm10Value")),
        "pm25": clean_int(it.get("pm25Value")),
        "pm10Grade": clean_int(it.get("pm10Grade")),
        "pm25Grade": clean_int(it.get("pm25Grade")),
        "pm10Value24": clean_int(it.get("pm10Value24")),
        "pm25Value24": clean_int(it.get("pm25Value24")),
        "o3": clean_number(it.get("o3Value")),
        "o3Text": clean_text(it.get("o3Value")),
        "no2": clean_number(it.get("no2Value")),
        "no2Text": clean_text(it.get("no2Value")),
        "co": clean_number(it.get("coValue")),
        "coText": clean_text(it.get("coValue")),
        "so2": clean_number(it.get("so2Value")),
        "so2Text": clean_text(it.get("so2Value")),
        "khai": clean_int(it.get("khaiValue")),
        "khaiGrade": clean_int(it.get("khaiGrade")),
        "mangName": clean_text(it.get("mangName")),
    }
    return rec


def fetch_dust(service_key, deadline=None):
    data = http_get_json(
        AIR_URL,
        {
            "serviceKey": service_key,
            "returnType": "json",
            "numOfRows": 24,
            "pageNo": 1,
            "stationName": STATION_NAME,
            "dataTerm": "DAILY",
            "ver": "1.3",
        },
        deadline=deadline,
    )
    resp = (data or {}).get("response") or {}
    header = resp.get("header") or {}
    code = str(header.get("resultCode", ""))
    if code != "00":
        raise RuntimeError("AirKorea resultCode=%s resultMsg=%s" % (code, clean_text(header.get("resultMsg"))))

    body = resp.get("body") or {}
    items = body.get("items")
    if isinstance(items, dict):
        items = items.get("item")
    if isinstance(items, dict):
        items = [items]
    if not isinstance(items, list):
        items = []

    recs = []
    for it in items:
        if isinstance(it, dict):
            r = parse_air_item(it)
            if r:
                recs.append(r)
    if not recs:
        raise RuntimeError("AirKorea returned no measurement records")

    recs.sort(key=lambda r: r["dataTime"])  # chronological: oldest -> newest
    latest = recs[-1]

    pm10 = latest["pm10"]
    pm25 = latest["pm25"]
    g10 = latest["pm10Grade"]
    g25 = latest["pm25Grade"]
    grades = [g for g in (g10, g25) if g in (1, 2, 3, 4)]
    worst = max(grades) if grades else grade_from_values(pm10, pm25)
    if worst is None:
        worst = 1

    hourly = [
        {"dataTime": r["dataTime"], "pm10": r["pm10"], "pm25": r["pm25"]}
        for r in recs[-24:]
    ]

    data_time = latest["dataTime"]
    time_label = data_time.split(" ")[-1] if " " in data_time else data_time

    return {
        "station": STATION_NAME,
        "stationLabel": STATION_LABEL,
        "dataTime": data_time,
        "timeLabel": time_label,
        "pm10": pm10,
        "pm25": pm25,
        "pm10Grade": g10,
        "pm25Grade": g25,
        "pm10GradeText": GRADE_TEXT.get(g10, "-"),
        "pm25GradeText": GRADE_TEXT.get(g25, "-"),
        "pm10Value24": latest["pm10Value24"],
        "pm25Value24": latest["pm25Value24"],
        "o3": latest["o3"],
        "o3Text": latest["o3Text"],
        "no2": latest["no2"],
        "no2Text": latest["no2Text"],
        "co": latest["co"],
        "coText": latest["coText"],
        "so2": latest["so2"],
        "so2Text": latest["so2Text"],
        "khai": latest["khai"],
        "khaiGrade": latest["khaiGrade"],
        "khaiGradeText": GRADE_TEXT.get(latest["khaiGrade"], "-"),
        "gradeKey": GRADE_KEY.get(worst, "good"),
        "grade": GRADE_TEXT.get(worst, "좋음"),
        "hourly": hourly,
    }


# ---------------------------------------------------------------------------
# KMA lightning
# ---------------------------------------------------------------------------
def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0088
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(min(1.0, math.sqrt(a)))


def bearing_deg(lat1, lon1, lat2, lon2):
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0


def _first(it, keys):
    for k in keys:
        if k in it and it.get(k) not in (None, ""):
            return it.get(k)
    return None


def _parse_strike_time(v, fallback_dt):
    """Return KST datetime for a strike's dateTime string, or fallback."""
    if v is None:
        return fallback_dt
    s = str(v).strip()
    for fmt in ("%Y%m%d%H%M%S", "%Y%m%d%H%M", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.datetime.strptime(s, fmt).replace(tzinfo=KST)
        except ValueError:
            continue
    return fallback_dt


def enumerate_strikes(items, ref_dt):
    out = []
    for it in items:
        if not isinstance(it, dict):
            continue
        lat = clean_number(_first(it, ("wgs84Lat", "lat", "latitude")))
        lon = clean_number(_first(it, ("wgs84Lon", "lon", "longitude")))
        if lat is None or lon is None:
            continue
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            continue
        km = haversine_km(STATION_LAT, STATION_LON, lat, lon)
        brg = bearing_deg(STATION_LAT, STATION_LON, lat, lon)
        inten = clean_number(_first(it, ("intensity", "lgtIntens", "intensityKaj", "ka")))
        raw_type = str(_first(it, ("lgtType", "type", "lgtTypeNm")) or "").strip().upper()
        stype = "ic" if ("IC" in raw_type or raw_type == "2") else "cg"
        stime = _parse_strike_time(_first(it, ("dateTime", "tm", "time")), ref_dt)
        ago = max(0.0, round((ref_dt - stime).total_seconds() / 60.0, 1))
        out.append(
            {
                "km": round(km, 1),
                "brg": int(round(brg)) % 360,
                "type": stype,
                "ka": int(round(inten)) if inten is not None else None,
                "lat": round(lat, 4),
                "lon": round(lon, 4),
                "time": stime.strftime("%Y-%m-%d %H:%M") if stime != ref_dt else "-",
                "ago": ago,
            }
        )
    out.sort(key=lambda s: s["km"])
    return out


def fetch_lightning(service_key, now_kst, deadline=None):
    # The KMA getLgt feed is published with a short lag; try a few recent
    # observation timestamps (20 min ago first) and take the newest with data.
    offsets = (20, 15, 25, 10, 30, 5)
    candidates = []
    seen = set()
    for mins in offsets:
        t = (now_kst - datetime.timedelta(minutes=mins)).replace(second=0, microsecond=0)
        stamp = t.strftime("%Y%m%d%H%M")
        if stamp not in seen:
            seen.add(stamp)
            candidates.append(t)

    ref_dt = candidates[0]
    result_code = "03"
    body_items = []
    total_count = None
    got_any = False

    for t in candidates:
        params = {
            "ServiceKey": service_key,
            "pageNo": 1,
            "numOfRows": 100,
            "dataType": "JSON",
            "lgtType": 1,
            "dateTime": t.strftime("%Y%m%d%H%M"),
        }
        data = http_get_json(LGT_URL, params, deadline=deadline)
        resp = (data or {}).get("response") or {}
        header = resp.get("header") or {}
        code = str(header.get("resultCode", ""))
        if code == "03":
            # NO_DATA: no ground lightning strikes recorded at that time
            continue
        if code != "00":
            raise RuntimeError(
                "KMA lightning resultCode=%s resultMsg=%s" % (code, clean_text(header.get("resultMsg")))
            )
        body = resp.get("body") or {}
        total_count = clean_int(body.get("totalCount"))
        items = body.get("items")
        if isinstance(items, dict):
            items = items.get("item")
        if isinstance(items, dict):
            items = [items]
        if isinstance(items, list):
            body_items = items
        ref_dt = t
        result_code = "00"
        got_any = True
        break

    ref_dt = ref_dt.replace(second=0, microsecond=0)
    strikes = enumerate_strikes(body_items, ref_dt) if got_any else []
    within50 = [s for s in strikes if s["km"] <= 50.0]
    within30 = [s for s in within50 if s["km"] <= 30.0]
    within10 = [s for s in within50 if s["km"] <= 10.0]
    nearest = within50[0]["km"] if within50 else None

    if not within50:
        status = "safe"
        status_text = "안전"
        message = "반경 50km 내 지면 낙뢰 없음"
    elif nearest is not None and nearest <= 10:
        status = "alarm"
        status_text = "경보"
        message = "반경 10km 내 지면 낙뢰 %d건 · 최근접 %skm" % (len(within10), nearest)
    else:
        status = "warn"
        status_text = "주의"
        message = "반경 50km 내 지면 낙뢰 %d건 · 최근접 %skm" % (len(within50), nearest)

    return {
        "queryTime": ref_dt.strftime("%Y-%m-%d %H:%M"),
        "timeLabel": ref_dt.strftime("%H:%M"),
        "lgtType": 1,
        "resultCode": result_code,
        "noData": not got_any,
        "count": len(within50),
        "within50kmCount": len(within50),
        "within30kmCount": len(within30),
        "within10kmCount": len(within10),
        "nearestKm": nearest,
        "status": status,
        "statusText": status_text,
        "message": message,
        "strikes": within50[:40],
        "totalCount": total_count,
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def read_existing():
    try:
        with open(OUT_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def write_atomic(path, payload):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, path)


def _valid_dust(d):
    return (
        isinstance(d, dict)
        and isinstance(d.get("pm10"), (int, float))
        and not isinstance(d.get("pm10"), bool)
        and isinstance(d.get("pm25"), (int, float))
    )


def _valid_lightning(l):
    return isinstance(l, dict) and str(l.get("queryTime") or "") not in ("", "-")


def main():
    key = os.environ.get("DATA_GO_KR_API_KEY", "").strip()
    if not key:
        warn("DATA_GO_KR_API_KEY is not set — nothing to do.")
        return 2

    now_kst = datetime.datetime.now(KST)
    prev = read_existing()
    prev_dust = prev.get("dust") if isinstance(prev, dict) else None
    prev_lgt = prev.get("lightning") if isinstance(prev, dict) else None

    # Each source is fetched independently: one upstream timeout must never
    # prevent the other source from being refreshed.
    dust = None
    dust_ok = False
    dust_err = None
    try:
        dust = fetch_dust(key, deadline=time.monotonic() + SECTION_BUDGET_SEC)
        dust_ok = True
        log(
            "AirKorea %s — PM10 %s / PM2.5 %s (%s), KHAI %s (%s), hourly=%d"
            % (
                dust["dataTime"],
                dust["pm10"],
                dust["pm25"],
                dust["grade"],
                dust["khai"],
                dust["khaiGradeText"],
                len(dust["hourly"]),
            )
        )
    except Exception as e:
        dust_err = _mask(str(e))
        warn("AirKorea dust fetch failed (%s)" % dust_err)

    lightning = None
    lgt_ok = False
    lgt_err = None
    try:
        lightning = fetch_lightning(key, now_kst, deadline=time.monotonic() + SECTION_BUDGET_SEC)
        lgt_ok = True
        log(
            "KMA lightning %s — within50km=%d nearest=%s status=%s (%s)"
            % (
                lightning["queryTime"],
                lightning["within50kmCount"],
                lightning["nearestKm"],
                lightning["status"],
                lightning["resultCode"],
            )
        )
    except Exception as e:
        lgt_err = _mask(str(e))
        warn("KMA lightning fetch failed (%s)" % lgt_err)

    warnings = []
    if not dust_ok:
        warnings.append("dust: " + (dust_err or "fetch failed"))
    if not lgt_ok:
        warnings.append("lightning: " + (lgt_err or "fetch failed"))

    # Preserve the last valid block from data/live.json for whichever side failed.
    dust_stale = False
    if not dust_ok and _valid_dust(prev_dust):
        dust = dict(prev_dust)
        dust["stale"] = True
        dust_stale = True
        warn("preserving previous dust block from existing live.json (stale=true)")
    lgt_stale = False
    if not lgt_ok and _valid_lightning(prev_lgt):
        lightning = dict(prev_lgt)
        lightning["stale"] = True
        lgt_stale = True
        warn("preserving previous lightning block from existing live.json (stale=true)")

    fresh = int(dust_ok) + int(lgt_ok)
    if fresh == 0:
        warn("both sources failed — existing data/live.json left untouched")
        return 1

    if dust is None or lightning is None:
        missing = []
        if dust is None:
            missing.append("dust")
        if lightning is None:
            missing.append("lightning")
        warn(
            "no usable %s data (fresh fetch failed and no valid cached block) — "
            "existing data/live.json left untouched" % "/".join(missing)
        )
        return 1

    status = "ok" if fresh == 2 else "partial"

    payload = {
        "schema": 1,
        "status": status,
        "warnings": warnings,
        "sections": {
            "dust": {"ok": dust_ok, "stale": dust_stale, "error": dust_err},
            "lightning": {"ok": lgt_ok, "stale": lgt_stale, "error": lgt_err},
        },
        "generatedAt": now_kst.isoformat(timespec="seconds"),
        "generatedAtKst": now_kst.strftime("%Y-%m-%d %H:%M KST"),
        "generatedAtUtc": now_kst.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": {
            "dust": "AirKorea getMsrstnAcctoRltmMesureDnsty (station: 동춘)",
            "lightning": "KMA getLgt (lgtType=1, ground strikes)",
        },
        "station": {
            "name": STATION_NAME,
            "label": STATION_LABEL,
            "lat": STATION_LAT,
            "lon": STATION_LON,
        },
        "dust": dust,
        "lightning": lightning,
    }

    write_atomic(OUT_PATH, payload)
    log(
        "wrote %s (status=%s, dust=%s, lightning=%s)"
        % (
            OUT_PATH,
            status,
            ("fresh:" + dust["gradeKey"]) if dust_ok else "stale",
            ("fresh:" + lightning["status"]) if lgt_ok else "stale",
        )
    )
    if warnings:
        warn("partial refresh — warnings: " + " | ".join(warnings))
    return 0


if __name__ == "__main__":
    sys.exit(main())
