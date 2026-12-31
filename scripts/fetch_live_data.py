#!/usr/bin/env python3
"""Fetch live AirKorea dust + KMA lightning data for every LightCare site.

- Per-site AirKorea stations (verified against the live API):
    songdo    → 송도     (인천 연수구 송도동)
    cheonghak → 동춘     (인천 연수구 동춘/청학 권역)
    hwaseong  → 새솔동   (경기 화성시 새솔동)
    geomdan   → 검단     (인천 서구 검단)
- KMA getLgt is a national feed; each site gets its own strike list counted
  from that site's neighborhood-center coordinates.
- Reads the public-data portal key from the DATA_GO_KR_API_KEY environment
  variable only. The key is never printed, logged, or written to a file.
- Zero third-party dependencies (Python 3 standard library only).
- Writes data/live.json next to the repository root. Schema 2 adds a `sites`
  map while keeping the legacy top-level `air`/`dust`/`lightning` fields
  (cheonghak = default) so older pages never break.
- Each site's air section and the shared lightning section are isolated: if
  one fails after retries, the previous valid block for that site from
  data/live.json is kept (marked stale=true) while the rest refreshes; the
  result records status="partial" and warnings=[...] and still exits 0 so the
  workflow commits the good data. Exit code 1 only when everything fails, or
  when the default (cheonghak) block has no usable data to keep the legacy
  top-level fields intact.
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

# Per-site public monitoring references. Coordinates are neighborhood-level
# centers for the lightning radius rings — NOT the user's home address / exact
# home coordinates. Station names were verified against the live AirKorea
# getMsrstnAcctoRltmMesureDnsty response.
SITES = [
    {
        "id": "songdo",
        "label": "송도 더샵 센트럴",
        "station": "송도",
        "stationLabel": "인천 연수구(송도 측정소)",
        "lat": 37.386,
        "lon": 126.643,
    },
    {
        "id": "cheonghak",
        "label": "청학 롯데캐슬",
        "station": "동춘",
        "stationLabel": "인천 연수구(동춘 권역)",
        "lat": 37.422,
        "lon": 126.670,
    },
    {
        "id": "hwaseong",
        "label": "화성 별솔공원",
        "station": "새솔동",
        "stationLabel": "경기 화성시(새솔동 측정소)",
        "lat": 37.285,
        "lon": 126.815,
    },
    {
        "id": "geomdan",
        "label": "검단 호반써밋",
        "station": "검단",
        "stationLabel": "인천 서구(검단 측정소)",
        "lat": 37.595,
        "lon": 126.673,
    },
]
DEFAULT_SITE_ID = "cheonghak"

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


def fetch_dust(service_key, station_name, station_label, deadline=None):
    data = http_get_json(
        AIR_URL,
        {
            "serviceKey": service_key,
            "returnType": "json",
            "numOfRows": 24,
            "pageNo": 1,
            "stationName": station_name,
            "dataTerm": "DAILY",
            "ver": "1.3",
        },
        deadline=deadline,
    )
    resp = (data or {}).get("response") or {}
    header = resp.get("header") or {}
    code = str(header.get("resultCode", ""))
    if code != "00":
        raise RuntimeError(
            "AirKorea[%s] resultCode=%s resultMsg=%s" % (station_name, code, clean_text(header.get("resultMsg")))
        )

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
        raise RuntimeError("AirKorea[%s] returned no measurement records" % station_name)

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
        "station": station_name,
        "stationLabel": station_label,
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


def enumerate_strikes(items, ref_dt, center_lat, center_lon):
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
        km = haversine_km(center_lat, center_lon, lat, lon)
        brg = bearing_deg(center_lat, center_lon, lat, lon)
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


def fetch_lightning_raw(service_key, now_kst, deadline=None):
    """Fetch the national KMA getLgt feed once; returns raw strikes + ref time."""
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
    return {
        "ref_dt": ref_dt,
        "result_code": result_code,
        "got_any": got_any,
        "items": body_items,
        "total_count": total_count,
    }


def summarize_lightning(raw, center_lat, center_lon):
    """Count strikes within 50/30/10 km of one site center from the raw feed."""
    ref_dt = raw["ref_dt"]
    got_any = raw["got_any"]
    strikes = enumerate_strikes(raw["items"], ref_dt, center_lat, center_lon) if got_any else []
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
        "resultCode": raw["result_code"],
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
        "totalCount": raw["total_count"],
    }


def fetch_lightning(service_key, now_kst, deadline=None, center_lat=None, center_lon=None):
    """Backward-compatible single-site wrapper (defaults to the cheonghak center)."""
    default_site = next(s for s in SITES if s["id"] == DEFAULT_SITE_ID)
    lat = default_site["lat"] if center_lat is None else center_lat
    lon = default_site["lon"] if center_lon is None else center_lon
    return summarize_lightning(fetch_lightning_raw(service_key, now_kst, deadline=deadline), lat, lon)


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


def _site_station_dict(site):
    return {
        "name": site["station"],
        "label": site["stationLabel"],
        "lat": site["lat"],
        "lon": site["lon"],
    }


def main():
    key = os.environ.get("DATA_GO_KR_API_KEY", "").strip()
    if not key:
        warn("DATA_GO_KR_API_KEY is not set — nothing to do.")
        return 2

    now_kst = datetime.datetime.now(KST)
    prev_raw = read_existing()
    prev = prev_raw if isinstance(prev_raw, dict) else {}
    prev_sites = prev.get("sites") if isinstance(prev.get("sites"), dict) else {}
    # Legacy top-level block (cheonghak). Older live.json files only had `dust`.
    prev_legacy_dust = prev.get("air") if isinstance(prev.get("air"), dict) else prev.get("dust")
    prev_legacy_lgt = prev.get("lightning") if isinstance(prev.get("lightning"), dict) else None

    # Fetch every site's AirKorea station in parallel and the KMA feed once.
    # One upstream timeout must never prevent the others from refreshing.
    air_results = {}
    raw_lgt = None
    lgt_err = None
    try:
        from concurrent.futures import ThreadPoolExecutor, as_completed

        with ThreadPoolExecutor(max_workers=len(SITES) + 1) as ex:
            air_futs = {
                ex.submit(
                    fetch_dust,
                    key,
                    s["station"],
                    s["stationLabel"],
                    time.monotonic() + SECTION_BUDGET_SEC,
                ): s
                for s in SITES
            }
            lgt_fut = ex.submit(
                fetch_lightning_raw, key, now_kst, time.monotonic() + SECTION_BUDGET_SEC
            )
            for fut in as_completed(air_futs):
                s = air_futs[fut]
                try:
                    air_results[s["id"]] = (fut.result(), None)
                except Exception as e:  # noqa: BLE001 — isolate one station
                    air_results[s["id"]] = (None, _mask(str(e)))
            try:
                raw_lgt = lgt_fut.result()
            except Exception as e:  # noqa: BLE001 — isolate lightning
                lgt_err = _mask(str(e))
    except Exception as e:  # noqa: BLE001 — thread pool setup failure: fall back to sequential
        warn("parallel fetch failed (%s) — retrying sequentially" % _mask(str(e)))
        for s in SITES:
            if s["id"] in air_results:
                continue
            try:
                air_results[s["id"]] = (
                    fetch_dust(key, s["station"], s["stationLabel"], time.monotonic() + SECTION_BUDGET_SEC),
                    None,
                )
            except Exception as e2:  # noqa: BLE001
                air_results[s["id"]] = (None, _mask(str(e2)))
        if raw_lgt is None and lgt_err is None:
            try:
                raw_lgt = fetch_lightning_raw(key, now_kst, time.monotonic() + SECTION_BUDGET_SEC)
            except Exception as e3:  # noqa: BLE001
                lgt_err = _mask(str(e3))

    warnings = []
    lgt_ok = raw_lgt is not None
    if not lgt_ok:
        warn("KMA lightning fetch failed (%s)" % (lgt_err or "fetch failed"))
        warnings.append("lightning: " + (lgt_err or "fetch failed"))

    air_ok_count = 0
    sites_out = {}

    for s in SITES:
        sid = s["id"]
        air, air_err = air_results.get(sid, (None, "not fetched"))
        prev_site = prev_sites.get(sid) if isinstance(prev_sites.get(sid), dict) else {}

        # ---- air (AirKorea) ----
        air_ok = air is not None
        air_stale = False
        if air_ok:
            air_ok_count += 1
            log(
                "AirKorea %s [%s] — %s PM10 %s / PM2.5 %s (%s), KHAI %s (%s), hourly=%d"
                % (
                    s["label"],
                    s["station"],
                    air["dataTime"],
                    air["pm10"],
                    air["pm25"],
                    air["grade"],
                    air["khai"],
                    air["khaiGradeText"],
                    len(air["hourly"]),
                )
            )
        else:
            warnings.append("%s.air: %s" % (sid, air_err or "fetch failed"))
            cached = prev_site.get("air") if isinstance(prev_site.get("air"), dict) else None
            if sid == DEFAULT_SITE_ID and not _valid_dust(cached):
                cached = prev_legacy_dust
            if _valid_dust(cached):
                air = dict(cached)
                air["stale"] = True
                air_stale = True
                warn("%s air failed — preserving previous air block (stale=true)" % sid)
            else:
                air = None
                warn("%s air failed with no cached block" % sid)

        # ---- lightning (shared KMA feed, per-site distance rings) ----
        lgt_stale = False
        lgt = None
        if lgt_ok:
            lgt = summarize_lightning(raw_lgt, s["lat"], s["lon"])
            log(
                "KMA lightning %s — %s within50km=%d nearest=%s status=%s (%s)"
                % (
                    s["label"],
                    lgt["queryTime"],
                    lgt["within50kmCount"],
                    lgt["nearestKm"],
                    lgt["status"],
                    lgt["resultCode"],
                )
            )
        else:
            cached = prev_site.get("lightning") if isinstance(prev_site.get("lightning"), dict) else None
            if sid == DEFAULT_SITE_ID and not _valid_lightning(cached):
                cached = prev_legacy_lgt
            if _valid_lightning(cached):
                lgt = dict(cached)
                lgt["stale"] = True
                lgt_stale = True
                warn("%s lightning failed — preserving previous lightning block (stale=true)" % sid)
            else:
                lgt = None

        sites_out[sid] = {
            "id": sid,
            "label": s["label"],
            "station": _site_station_dict(s),
            "sections": {
                "air": {"ok": air_ok, "stale": air_stale, "error": None if air_ok else air_err},
                "lightning": {
                    "ok": lgt_ok,
                    "stale": lgt_stale,
                    "error": None if lgt_ok else lgt_err,
                },
            },
            "air": air,
            "lightning": lgt,
        }

    default = sites_out.get(DEFAULT_SITE_ID) or {}
    legacy_air = default.get("air")
    legacy_lgt = default.get("lightning")
    legacy_air_ok = default.get("sections", {}).get("air", {}).get("ok", False)
    legacy_lgt_ok = default.get("sections", {}).get("lightning", {}).get("ok", False)

    fresh_any = air_ok_count + (1 if lgt_ok else 0)
    if fresh_any == 0:
        warn("all sources failed — existing data/live.json left untouched")
        return 1

    if legacy_air is None or legacy_lgt is None:
        missing = []
        if legacy_air is None:
            missing.append("default(%s).air" % DEFAULT_SITE_ID)
        if legacy_lgt is None:
            missing.append("default(%s).lightning" % DEFAULT_SITE_ID)
        warn(
            "no usable %s data (fresh fetch failed and no valid cached block) — "
            "existing data/live.json left untouched" % "/".join(missing)
        )
        return 1

    all_ok = all(
        (v.get("sections", {}).get("air", {}).get("ok", False))
        and (v.get("sections", {}).get("lightning", {}).get("ok", False))
        for v in sites_out.values()
    )
    status = "ok" if all_ok else "partial"

    default_site = next(s for s in SITES if s["id"] == DEFAULT_SITE_ID)
    payload = {
        "schema": 2,
        "status": status,
        "warnings": warnings,
        "sections": {
            "dust": {
                "ok": legacy_air_ok,
                "stale": bool(legacy_air.get("stale")),
                "error": default.get("sections", {}).get("air", {}).get("error"),
            },
            "lightning": {
                "ok": legacy_lgt_ok,
                "stale": bool(legacy_lgt.get("stale")),
                "error": default.get("sections", {}).get("lightning", {}).get("error"),
            },
        },
        "generatedAt": now_kst.isoformat(timespec="seconds"),
        "generatedAtKst": now_kst.strftime("%Y-%m-%d %H:%M KST"),
        "generatedAtUtc": now_kst.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": {
            "dust": "AirKorea getMsrstnAcctoRltmMesureDnsty (stations: "
            + ", ".join(s["station"] for s in SITES)
            + ")",
            "lightning": "KMA getLgt (lgtType=1, ground strikes)",
        },
        # Legacy top-level block = default site (cheonghak) so older pages keep working.
        "station": _site_station_dict(default_site),
        "air": legacy_air,
        "dust": legacy_air,
        "lightning": legacy_lgt,
        "sites": sites_out,
    }

    write_atomic(OUT_PATH, payload)
    log(
        "wrote %s (status=%s, sites=%d/%d air fresh, lightning=%s)"
        % (
            OUT_PATH,
            status,
            air_ok_count,
            len(SITES),
            "fresh" if lgt_ok else "stale",
        )
    )
    if warnings:
        warn("partial refresh — warnings: " + " | ".join(warnings))
    return 0


if __name__ == "__main__":
    sys.exit(main())
