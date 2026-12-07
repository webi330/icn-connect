#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ICN CONNECT 데이터 갱신 스크립트

공공데이터포털 "인천국제공항공사_항공기 운항 현황 상세 조회" API를 호출해서
Terminal 2 의 도착/출발 항공편을 정리하고, 화면(index.html)이 읽는 data.js 를 만듭니다.
작업 스케줄러(Windows) 또는 cron(리눅스)에서 5분 또는 10분마다 실행하는 용도입니다.

사용법
  python icn_gate_sync.py --probe   API 응답 필드를 확인합니다. (호출 2회, 파일을 만들지 않음)
  python icn_gate_sync.py --demo    API 없이 샘플 data.js 를 만듭니다. (화면과 폴더 권한 점검용)
  python icn_gate_sync.py           정식 실행: API 호출 후 data.js 갱신

필요 환경: Python 3.8 이상 (추가 설치 없음)
설정: 이 파일과 같은 폴더의 config.ini
"""
import argparse
import configparser
import json
import os
import re
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

HERE = os.path.dirname(os.path.abspath(__file__))
STATE_PATH = os.environ.get("ICN_STATE_PATH") or os.path.join(HERE, "sync_state.json")
LOG_PATH = os.path.join(HERE, "sync.log")

# ---------------------------------------------------------------------------
# 응답 필드 이름 매핑
# API 응답의 영문 필드 이름은 --probe 결과로 확인한 뒤 아래 목록을 맞춥니다.
# 앞쪽 이름부터 찾고, 없으면 contains 에 적은 글자가 들어간 필드를 찾습니다.
# ---------------------------------------------------------------------------
FIELDS = {
    "flight":   (["flightId", "flightid", "flightNo"], ()),
    "gate":     (["gateNumber", "gatenumber", "gate"], ()),
    "stand":    (["fstandPosition", "standPosition", "stand"], ()),
    "terminal": (["terminalId", "terminalid", "terminal"], ()),
    "apt_code": (["airportCode", "airportcode"], ()),
    "apt_name": (["airport", "airportName"], ()),
    "sched":    (["scheduleDatetime", "scheduleDateTime", "scheduledatetime"], ("schedule",)),
    "est":      (["estimatedDatetime", "estimatedDateTime", "estimateddatetime"], ("estimated", "changed")),
    "actual":   (["actualDatetime", "actualDateTime"], ("actual",)),
    "reg":      (["acReg", "registrationNo", "regNo", "aircraftRegNo", "acRegNo", "aircraftRegistration"], ("reg",)),
    "type":     (["acType", "aircraftSubtype", "aircraftSubType", "acSubType", "subtype"], ("subtype", "actype", "aircrafttype")),
    "remark":   (["remark", "status"], ("remark",)),
    "master":   (["masterflightid", "masterFlightId"], ("master",)),
}


# 공공데이터포털 표준 오류 코드 (인증키, 승인, 한도 문제를 바로 알아볼 수 있게 설명을 붙입니다)
API_ERRORS = {
    "01": "서비스 내부 오류", "02": "데이터베이스 오류", "03": "조회된 데이터가 없습니다", "04": "서버 연결 오류(HTTP)",
    "05": "서비스 연결 시간 초과(제공 기관 서버의 응답 지연)", "10": "요청 변수가 잘못되었습니다", "11": "필수 요청 변수가 없습니다",
    "12": "해당 서비스를 찾을 수 없습니다(호출 주소 확인)", "20": "서비스 접근이 거부되었습니다(활용신청 승인 여부 확인)",
    "21": "인증키가 일시적으로 사용 중지되었습니다", "22": "하루 호출 한도를 넘었습니다", "30": "등록되지 않은 인증키입니다(인증키 확인)",
    "31": "활용 기간이 만료되었습니다", "32": "등록되지 않은 IP 입니다", "33": "서명되지 않은 호출입니다", "99": "알 수 없는 오류",
}


class ApiError(Exception):
    pass


def api_error_text(body, http_code=None):
    """공공데이터포털이 돌려주는 오류 본문(JSON 또는 XML)에서 오류 코드를 찾아 읽기 쉬운 문장으로. 코드가 없으면 None."""
    m = re.search(r'returnReasonCode["\']?\s*[:>]\s*["\']?\s*(\d+)', body)
    if not m:
        return None
    code = m.group(1).zfill(2)
    am = re.search(r'returnAuthMsg["\']?\s*[:>]\s*["\']?\s*([^"<\n]+)', body) or re.search(r'errMsg["\']?\s*[:>]\s*["\']?\s*([^"<\n]+)', body)
    extra = " [%s]" % am.group(1).strip() if am else ""
    return "API 오류 %s%s: %s%s" % (code, " (HTTP %s)" % http_code if http_code else "", API_ERRORS.get(code, ""), extra)


class BudgetExceeded(Exception):
    pass


def log(msg):
    line = "%s %s" % (datetime.now().strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line)
    try:
        if os.path.exists(LOG_PATH) and os.path.getsize(LOG_PATH) > 1000000:
            os.replace(LOG_PATH, LOG_PATH + ".old")
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def load_config(path):
    cp = configparser.ConfigParser(interpolation=None)
    if not cp.read(path, encoding="utf-8"):
        sys.exit("설정 파일을 찾을 수 없습니다: %s" % path)
    return cp


def mask(text, key):
    if not key:
        return text
    for k in {key, urllib.parse.quote(key, safe="")}:
        text = text.replace(k, "***")
    return text


# ---------------------------------------------------------------------------
# API 호출
# ---------------------------------------------------------------------------
class Budget:
    """하루 호출 횟수를 세어서 한도를 넘지 않게 합니다."""

    def __init__(self, state, limit):
        today = datetime.now().strftime("%Y%m%d")
        if state.get("date") != today:
            state["date"] = today
            state["calls"] = 0
        self.state = state
        self.limit = limit
        self.lock = threading.Lock()

    def use(self):
        with self.lock:
            if self.state["calls"] >= self.limit:
                raise BudgetExceeded("오늘 호출 한도(%d회)에 도달했습니다." % self.limit)
            self.state["calls"] += 1

    @property
    def calls(self):
        return self.state["calls"]


def call_api(cfg, op, params, budget=None, timeout=None, retries=None):
    base = cfg.get("api", "base_url").rstrip("/")
    # 인증키는 환경변수 ICN_SERVICE_KEY 가 있으면 그것을 우선 사용합니다. (GitHub Actions 의 Secrets 용)
    key = urllib.parse.unquote((os.environ.get("ICN_SERVICE_KEY") or cfg.get("api", "service_key", fallback="")).strip())
    if not key or "인증키" in key:
        raise ApiError("인증키가 비어 있습니다. config.ini 의 service_key 또는 환경변수 ICN_SERVICE_KEY 를 확인해 주세요.")
    q = dict(serviceKey=key, type="json")
    q.update(params)
    url = "%s/%s?%s" % (base, op, urllib.parse.urlencode(q, quote_via=urllib.parse.quote))
    req = urllib.request.Request(url, headers={"User-Agent": "icn-connect-sync/1.0", "Accept": "application/json"})
    timeout = timeout if timeout is not None else cfg.getint("api", "timeout_sec", fallback=20)
    retries = retries if retries is not None else cfg.getint("api", "retries", fallback=1)   # 시간 초과나 서버 오류(5xx)일 때만 다시 시도
    timeout_msg = "API 응답이 %d초 안에 오지 않았습니다 (시간 초과)" % timeout
    text, last = None, None
    for attempt in range(retries + 1):
        if budget is not None:
            budget.use()                                       # 다시 시도한 호출도 하루 호출 횟수에 포함
        if attempt:
            time.sleep(min(10, 3 * attempt))
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                text = r.read().decode("utf-8", "replace")
            break
        except urllib.error.HTTPError as e:
            body = e.read()[:600].decode("utf-8", "replace")
            last = ApiError(api_error_text(body, e.code) or "HTTP %s %s" % (e.code, mask(" ".join(body.split()), key)))
            if e.code < 500:
                raise last
        except urllib.error.URLError as e:
            if isinstance(e.reason, (socket.timeout, TimeoutError)):
                last = ApiError(timeout_msg)
            else:
                last = ApiError("접속 실패: %s" % mask(str(e.reason), key))
        except (socket.timeout, TimeoutError):
            last = ApiError(timeout_msg)
        except OSError as e:
            last = ApiError("네트워크 오류: %s" % mask(str(e), key))
    if text is None:
        raise last
    try:
        data = json.loads(text)
    except ValueError:
        msg = api_error_text(text)                                                       # 인증키 문제 등은 XML 로 옵니다
        if msg:
            raise ApiError(msg)
        raise ApiError("JSON이 아닌 응답입니다: %s" % mask(text[:300].replace("\n", " "), key))
    if isinstance(data, dict) and "OpenAPI_ServiceResponse" in data:                       # HTTP 200 으로 오는 오류 본문을 '데이터 없음'으로 오해하지 않게
        raise ApiError(api_error_text(json.dumps(data, ensure_ascii=False)) or "API 오류 응답: %s" % mask(json.dumps(data, ensure_ascii=False)[:200], key))
    header = (data.get("response") or {}).get("header") or {}
    code = str(header.get("resultCode", ""))
    if code and code not in ("00", "0"):
        raise ApiError("API 오류 %s: %s%s" % (code, API_ERRORS.get(code.zfill(2), ""), " [%s]" % header.get("resultMsg") if header.get("resultMsg") else ""))
    return data


def extract_items(data):
    body = (data.get("response") or {}).get("body") or {}
    items = body.get("items") or []
    if isinstance(items, dict):
        items = items.get("item") or []
    if isinstance(items, dict):
        items = [items]
    try:
        total = int(body.get("totalCount") or len(items))
    except (TypeError, ValueError):
        total = len(items)
    return items, total


def fetch_day(cfg, budget, op, date_str, timeout=None, retries=None, frm="0000", to="2400"):
    rows, page = [], 1
    per = cfg.getint("api", "rows_per_page", fallback=1000)
    while True:
        params = {
            "pageNo": page, "numOfRows": per,
            "searchdtCode": cfg.get("api", "searchdt_code", fallback="E"),
            "searchDate": date_str, "searchFrom": frm, "searchTo": to,
        }
        poc = cfg.get("api", "passenger_or_cargo", fallback="P").strip()
        if poc:                       # 제2터미널 여객기 전용 API 는 이 값이 필요 없으므로 비워 둡니다.
            params["passengerOrCargo"] = poc
        data = call_api(cfg, op, params, budget, timeout, retries)
        items, total = extract_items(data)
        rows.extend(items)
        if not items or len(rows) >= total or page >= 20:
            break
        page += 1
    return rows


def hhmm(m):
    return "2400" if m >= 1440 else "%02d%02d" % (m // 60, m % 60)


def fetch_day_sliced(cfg, budget, op, date_str):
    """하루 전체 조회가 시간 초과일 때: 하루를 몇 시간씩 나눠서 동시에 받아 합칩니다. 한 구간이라도 실패하면 전체를 실패로 봅니다."""
    hours = max(1, cfg.getint("api", "slice_hours", fallback=4))
    t = cfg.getint("api", "slice_timeout_sec", fallback=20)
    wins = [(h * 60, min(1440, (h + hours) * 60)) for h in range(0, 24, hours)]
    merged = {}
    with ThreadPoolExecutor(max_workers=len(wins)) as ex:
        futs = [ex.submit(fetch_day, cfg, budget, op, date_str, t, 0, hhmm(a), hhmm(b)) for a, b in wins]
        for f in futs:
            for it in f.result():
                merged[json.dumps(it, sort_keys=True, ensure_ascii=False)] = it       # 구간 경계에서 겹친 같은 항목은 하나로
    return list(merged.values())


def api_order(minute, todo):
    """도착과 출발 중 먼저 보낼 쪽을 실행할 때마다 번갈아 정합니다. (차례로 보낼 때 한쪽만 늘 뒤로 밀리지 않게)"""
    first = ("ARR", "DEP") if (minute // 3) % 2 == 0 else ("DEP", "ARR")
    return [d for d in first if d in todo]


def fetch_direction(cfg, budget, state, direction, op, ds, stamp):
    """오늘 데이터 받기: 하루 전체를 한 번에 받고, 시간 초과면 시간대를 나눠서 받습니다. 어느 쪽이 되는지는 기억해 두었다가 다음 실행에 씁니다.
    나눠 받기도 실패하면 한동안(slice_backoff_min) 나눠 받지 않습니다. (응답이 없는 서버에 요청을 쏟아붓지 않기 위해)"""
    label = "도착" if direction == "ARR" else "출발"
    slice_on = cfg.getint("api", "slice_hours", fallback=4) > 0
    full_gap = cfg.getint("api", "full_retry_min", fallback=30)
    off_gap = cfg.getint("api", "slice_backoff_min", fallback=30)
    modes = state.setdefault("mode", {})
    cur = modes.get(direction) or {}
    now = datetime.now()
    since = lambda t: (now - datetime.strptime(t, "%Y-%m-%dT%H:%M:%S")).total_seconds() / 60 if t else 1e9
    can_slice = slice_on and since(cur.get("slice_off")) >= off_gap
    try_full = True
    if can_slice and cur.get("mode") == "sliced" and cur.get("full_try"):
        try_full = since(cur["full_try"]) >= full_gap                            # 나눠 받기가 되는 동안은 일정 시간마다만 전체 조회를 다시 시험
    full_try = cur.get("full_try", stamp)
    t0 = time.time()
    if try_full:
        try:
            rows = fetch_day(cfg, budget, op, ds, retries=0 if slice_on else None)
            modes[direction] = {"mode": "full", "full_try": stamp}
            if cur.get("slice_off"):
                modes[direction]["slice_off"] = cur["slice_off"]
            log("%s 하루 전체 조회 성공: %d건, %.1f초" % (label, len(rows), time.time() - t0))
            return rows
        except ApiError as e:
            if not can_slice or "시간 초과" not in str(e):
                raise
            full_try = stamp
            log("%s 하루 전체 조회가 시간 초과되어 시간대를 나눠서 받습니다." % label)
    t1 = time.time()
    try:
        rows = fetch_day_sliced(cfg, budget, op, ds)
    except ApiError:
        modes[direction] = {"mode": "full", "full_try": stamp, "slice_off": stamp}
        log("%s 시간대 나눠 받기도 실패했습니다. %d분 동안은 나눠 받지 않고 하루 전체 조회만 시도합니다." % (label, off_gap))
        raise
    modes[direction] = {"mode": "sliced", "full_try": full_try}
    log("%s 시간대 나눠 받기 완료: %d건, %.1f초" % (label, len(rows), time.time() - t1))
    return rows


# ---------------------------------------------------------------------------
# 날씨 (RKSI METAR)
# ---------------------------------------------------------------------------
WX_PHEN = "(?:DZ|RA|SN|SG|IC|PL|GR|GS|UP|BR|FG|FU|VA|DU|SA|HZ|PY|PO|SQ|FC|SS|DS)"
WX_RE = re.compile(r"^[-+]?(?:VC)?(?:MI|BC|PR|DR|BL|SH|TS|FZ)*%s+$" % WX_PHEN)
WX_ONLY_RE = re.compile(r"^[-+]?(?:VC)?(?:TS|SH)$")


def parse_metar(raw, now=None):
    """METAR 한 줄을 화면이 읽는 형태로 바꿉니다. 시각은 한국 시간(KST)으로 바꿔서 'YYYY-MM-DDTHH:MM' 으로 둡니다."""
    raw = " ".join(str(raw).split()).rstrip("=").strip()                       # 보고서 끝 표시(=) 제거
    m = re.search(r"(?<![0-9A-Z])(\d{2})(\d{2})(\d{2})Z(?![A-Z0-9])", raw)
    if not m:
        return None
    day, hh, mi = int(m.group(1)), int(m.group(2)), int(m.group(3))
    now = now or datetime.now(timezone.utc)
    y, mo = now.year, now.month
    if day > now.day + 1:                                                        # 월초에 지난달 말일의 관측값을 읽는 경우
        y, mo = (y - 1, 12) if mo == 1 else (y, mo - 1)
    try:
        obs = datetime(y, mo, day, hh, mi, tzinfo=timezone.utc)
    except ValueError:
        return None
    out = {"raw": raw, "obs": (obs + timedelta(hours=9)).strftime("%Y-%m-%dT%H:%M"), "wx": [], "wspd": None, "wgst": None, "visM": None, "cigFt": None}
    body = raw[m.end():]
    for stop in (" RMK", " TEMPO", " BECMG"):                                    # 예보 구간은 현재 날씨가 아니므로 제외
        if stop in body:
            body = body.split(stop)[0]
    vis_done, layers = False, []
    for tok in body.split():
        if out["wspd"] is None:
            wm = re.fullmatch(r"(VRB|\d{3})(\d{2,3})(?:G(\d{2,3}))?(KT|MPS)", tok)
            if wm:
                f = 1.0 if wm.group(4) == "KT" else 1.94384
                out["wspd"] = int(round(int(wm.group(2)) * f))
                if wm.group(3):
                    out["wgst"] = int(round(int(wm.group(3)) * f))
                continue
        if tok == "CAVOK":
            out["visM"], vis_done = 9999, True
            continue
        if not vis_done:
            if re.fullmatch(r"\d{4}", tok):
                out["visM"], vis_done = int(tok), True
                continue
            sm = re.fullmatch(r"P?(\d{1,2})SM", tok)
            if sm:
                out["visM"], vis_done = (9999 if tok.startswith("P") else int(sm.group(1)) * 1609), True
                continue
        if WX_RE.match(tok) or WX_ONLY_RE.match(tok):
            out["wx"].append(tok)
            continue
        cm = re.fullmatch(r"(BKN|OVC|VV)(\d{3})(?:CB|TCU)?", tok)
        if cm:
            layers.append(int(cm.group(2)) * 100)
    out["cigFt"] = min(layers) if layers else None                               # 운고: 하늘의 절반 이상을 가린 가장 낮은 구름층
    return out


def http_text(url, timeout, retries=1):
    req = urllib.request.Request(url, headers={"User-Agent": "icn-connect-sync/1.0", "Accept": "text/plain,application/json"})
    last = None
    for attempt in range(retries + 1):
        if attempt:
            time.sleep(2)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            last = ApiError("HTTP %s" % e.code)
            if e.code < 500 and e.code != 429:
                raise last
        except urllib.error.URLError as e:
            last = ApiError("응답 시간 초과 (%d초)" % timeout) if isinstance(e.reason, (socket.timeout, TimeoutError)) else ApiError("접속 실패: %s" % e.reason)
        except (socket.timeout, TimeoutError):
            last = ApiError("응답 시간 초과 (%d초)" % timeout)
        except OSError as e:
            last = ApiError("네트워크 오류: %s" % e)
    raise last


def fetch_weather(cfg):
    """미국 항공기상센터(aviationweather.gov)에서 인천공항(RKSI)의 최신 METAR 를 받아 정리합니다. (인증키 필요 없음)"""
    st = cfg.get("weather", "station", fallback="RKSI").strip().upper()
    base = cfg.get("weather", "url", fallback="https://aviationweather.gov/api/data/metar").strip()
    text = http_text("%s?%s" % (base, urllib.parse.urlencode({"ids": st, "format": "raw", "hours": 3})), cfg.getint("weather", "timeout_sec", fallback=10))
    best = None
    for line in text.splitlines():
        if st not in line.upper():
            continue
        p = parse_metar(line)
        if p and (best is None or p["obs"] > best["obs"]):
            best = p
    if best is None:
        raise ApiError("%s 의 METAR 를 찾지 못했습니다" % st)
    return best


# ---------------------------------------------------------------------------
# 정리(정규화)
# ---------------------------------------------------------------------------
def pick(item, name):
    names, contains = FIELDS[name]
    low = dict((k.lower(), v) for k, v in item.items())
    for n in names:
        v = low.get(n.lower())
        if v not in (None, ""):
            return str(v).strip()
    for k, v in low.items():
        if v not in (None, "") and any(c in k for c in contains):
            return str(v).strip()
    return ""


def parse_dt(s):
    """'202611051435' 또는 '20261105143500' 형태를 ISO 문자열로. 실패하면 None."""
    digits = re.sub(r"\D", "", s or "")
    if len(digits) < 12:
        return None
    try:
        return datetime.strptime(digits[:12], "%Y%m%d%H%M").strftime("%Y-%m-%dT%H:%M")
    except ValueError:
        return None


def normalize(items, direction, cfg):
    tvals = set(v.strip().upper() for v in cfg.get("filter", "terminal_values", fallback="P03,T2").split(",") if v.strip())
    arr_done = set(v.strip() for v in cfg.get("filter", "arrived_remarks", fallback="도착,착륙").split(",") if v.strip())
    dep_done = set(v.strip() for v in cfg.get("filter", "departed_remarks", fallback="출발").split(",") if v.strip())
    done_remarks = arr_done if direction == "ARR" else dep_done
    out = {}
    for it in items:
        if tvals and pick(it, "terminal").upper() not in tvals:
            continue
        gate = re.sub(r"\D", "", pick(it, "gate")) or re.sub(r"\D", "", pick(it, "stand"))   # 게이트가 비어 있으면 주기장 값 사용, 236R 같은 값은 숫자만 사용
        sched = parse_dt(pick(it, "sched"))
        if not sched:
            continue                                   # 게이트가 없는 항공편도 '미배정' 줄에 보여주기 위해 남겨 둡니다.
        est = parse_dt(pick(it, "est"))
        actual = parse_dt(pick(it, "actual"))
        if not actual and pick(it, "remark") in done_remarks:
            actual = est or sched                         # 명시적 실제 시각이 없으면 '출발/도착' 상태일 때 변경 시각을 실제로 봄
        flight = pick(it, "flight")
        master = pick(it, "master")
        rec = {
            "dir": direction, "flight": flight, "reg": pick(it, "reg"), "type": pick(it, "type"),
            "gate": gate, "apt": pick(it, "apt_code"), "aptName": pick(it, "apt_name"),
            "sched": sched, "est": est if est and est != sched else None, "actual": actual,
        }
        is_master = (not master) or master == flight
        key = (direction, rec["reg"] or "%s|%s" % (gate, rec["apt"]), sched)   # 코드셰어 중복 제거
        prev = out.get(key)
        if prev is None or (is_master and not prev[1]):
            out[key] = (rec, is_master)
    return [v[0] for v in out.values()]


# ---------------------------------------------------------------------------
# 상태 파일, 출력
# ---------------------------------------------------------------------------
def _ts_ok(t):
    try:
        datetime.strptime(t, "%Y-%m-%dT%H:%M:%S")
        return True
    except (TypeError, ValueError):
        return False


def clean_state(st):
    """상태 파일에 예전 스크립트가 남긴 항목(예: 형식이 다른 weather)이나 깨진 값이 있어도 오류 없이 쓸 수 있게 정리합니다.
    이 스크립트가 쓰는 항목만 검사하고, 그 밖의 항목은 그대로 둡니다."""
    if not isinstance(st, dict):
        return {}
    if not isinstance(st.get("calls"), int):
        st.pop("calls", None)
        st.pop("date", None)
    days = st.get("days")
    if not isinstance(days, dict):
        st.pop("days", None)
    else:
        for k in list(days):
            e = days[k]
            if not isinstance(e, dict) or "flights" in e:                      # 예전 형식
                del days[k]
                continue
            for d in list(e):
                v = e[d]
                if d not in ("ARR", "DEP") or not (isinstance(v, dict) and _ts_ok(v.get("at")) and isinstance(v.get("flights"), list)):
                    del e[d]
    tried = st.get("tried")
    if not isinstance(tried, dict):
        st.pop("tried", None)
    else:
        for k in list(tried):
            if not _ts_ok(tried[k]):
                del tried[k]
    mode = st.get("mode")
    if not isinstance(mode, dict):
        st.pop("mode", None)
    else:
        for k in list(mode):
            v = mode[k]
            if not (isinstance(v, dict) and v.get("mode") in ("full", "sliced") and _ts_ok(v.get("full_try"))):
                del mode[k]
            elif v.get("slice_off") is not None and not _ts_ok(v.get("slice_off")):
                v.pop("slice_off", None)
    wx = st.get("wxcache")
    if wx is not None and not (isinstance(wx, dict) and _ts_ok(wx.get("at")) and isinstance(wx.get("data"), dict)):
        st.pop("wxcache", None)
    return st


def load_state():
    try:
        with open(STATE_PATH, encoding="utf-8") as f:
            return clean_state(json.load(f))
    except (OSError, ValueError):
        return {}


def save_state(state):
    try:
        with open(STATE_PATH, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False)
    except OSError as e:
        log("상태 파일을 저장하지 못했습니다: %s" % e)


def out_path(cfg):
    return os.environ.get("ICN_DATA_JS_PATH") or cfg.get("output", "data_js_path")


def write_data_js(path, payload):
    folder = os.path.dirname(os.path.abspath(path))
    os.makedirs(folder, exist_ok=True)
    text = "window.ICN_DATA = " + json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + ";\n"
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    os.replace(tmp, path)        # 화면이 쓰다 만 파일을 읽지 않도록 한 번에 교체


# ---------------------------------------------------------------------------
# 실행 모드
# ---------------------------------------------------------------------------
def run_sync(cfg):
    started = time.time()
    state = load_state()
    budget = Budget(state, cfg.getint("limits", "daily_call_limit", fallback=450))
    back = cfg.getint("filter", "days_back", fallback=1)
    ahead = cfg.getint("filter", "days_ahead", fallback=1)
    refresh_min = cfg.getint("limits", "neighbor_refresh_min", fallback=180)    # 어제, 내일 데이터는 이 간격(분)마다만 다시 받음
    stale_max = cfg.getint("limits", "stale_max_min", fallback=30)               # 갱신에 실패했을 때 이전 값을 쓸 수 있는 최대 시간(분)
    fresh_sec = cfg.getint("limits", "skip_if_fresh_sec", fallback=cfg.getint("limits", "skip_if_fresh_min", fallback=4) * 60)   # 방금 받은 값이 이 시간(초) 안이면 다시 부르지 않음
    retry_gap = cfg.getint("limits", "retry_gap_min", fallback=10)               # 어제, 내일 데이터 받기에 실패하면 이 시간(분) 동안은 다시 시도하지 않음
    nb_timeout = cfg.getint("api", "neighbor_timeout_sec", fallback=15)          # 어제, 내일 데이터는 덜 급하므로 짧게 기다리고 다시 시도하지 않음
    wx_on = cfg.getboolean("weather", "enabled", fallback=True)
    wx_refresh = cfg.getint("weather", "refresh_min", fallback=5)                # METAR 는 30분마다 나오지만 특보(SPECI)를 놓치지 않도록 자주 확인
    wx_stale = cfg.getint("weather", "stale_max_min", fallback=360)
    ops = {"ARR": cfg.get("api", "arrivals_op"), "DEP": cfg.get("api", "departures_op")}
    now = datetime.now()
    today = now.date()
    dates = [today + timedelta(days=i) for i in range(-back, ahead + 1)]
    keys = [d.strftime("%Y%m%d") for d in dates]
    today_ds = today.strftime("%Y%m%d")
    cache = state.setdefault("days", {})
    for k in list(cache):                                                       # 기간 밖이거나 예전 형식이면 버림
        if k not in keys or not isinstance(cache[k], dict) or "flights" in cache[k]:
            del cache[k]
    tried = state.setdefault("tried", {})
    state.setdefault("mode", {})
    stamp = now.strftime("%Y-%m-%dT%H:%M:%S")
    parse = lambda t: datetime.strptime(t, "%Y-%m-%dT%H:%M:%S")
    age = lambda got: (now - parse(got["at"])).total_seconds() / 60
    problems = []

    def due(ds, direction):
        got = cache.setdefault(ds, {}).get(direction)
        if ds == today_ds:
            return got is None or age(got) * 60 >= fresh_sec
        if got is not None and age(got) < refresh_min:
            return False
        t = tried.get(ds + direction)                                            # 최근에 실패했으면 잠시 쉼
        return not (t and (now - parse(t)).total_seconds() / 60 < retry_gap)

    # 1) 오늘 데이터와 날씨를 동시에 받아서 기다리는 시간을 줄입니다.
    todo = [d for d in ("ARR", "DEP") if due(today_ds, d)]
    wx_old = state.get("wxcache")
    wx_due = wx_on and (not wx_old or age(wx_old) >= wx_refresh)
    failed_today = False
    if todo or wx_due:
        order = api_order(now.minute, todo)
        parallel = cfg.getboolean("api", "parallel", fallback=True)               # false 면 도착, 출발을 차례로 (한쪽이 끝난 뒤 다른 쪽)
        with ThreadPoolExecutor(max_workers=1) as wx_ex, ThreadPoolExecutor(max_workers=max(1, len(order)) if parallel else 1) as api_ex:
            wf = wx_ex.submit(fetch_weather, cfg) if wx_due else None
            futs = {d: api_ex.submit(fetch_direction, cfg, budget, state, d, ops[d], today_ds, stamp) for d in order}
            for d in order:
                fut = futs[d]
                try:
                    cache[today_ds][d] = {"at": stamp, "flights": normalize(fut.result(), d, cfg)}
                except (ApiError, BudgetExceeded) as e:
                    failed_today = True
                    problems.append("%s %s: %s" % (today_ds, d, e))
                    log("%s %s 갱신 실패: %s" % (today_ds, "도착" if d == "ARR" else "출발", e))
            if wf is not None:
                try:
                    state["wxcache"] = {"at": stamp, "data": wf.result()}
                    log("날씨(METAR) 갱신: %s KST %s" % (state["wxcache"]["data"]["obs"][11:], state["wxcache"]["data"]["raw"][:80]))
                except (ApiError, OSError, ValueError) as e:
                    log("날씨(METAR) 갱신 실패(이전 값 사용): %s" % e)
    skipped = [d for d in ("ARR", "DEP") if d not in todo]

    # 2) 어제와 내일 데이터: 오늘 데이터가 정상일 때만 받습니다. (API 가 느릴 때 실행이 더 길어지는 것을 막음)
    nb_due = [(ds, d) for ds in keys if ds != today_ds for d in ("ARR", "DEP") if due(ds, d)]
    if nb_due and failed_today:
        log("API 응답이 불안정해서 어제, 내일 데이터 갱신 %d건은 이번에 건너뜁니다." % len(nb_due))
    elif nb_due:
        for ds, d in nb_due:
            tried[ds + d] = stamp
            try:
                rows = fetch_day(cfg, budget, ops[d], ds, timeout=nb_timeout, retries=0)
                cache[ds][d] = {"at": stamp, "flights": normalize(rows, d, cfg)}
            except (ApiError, BudgetExceeded) as e:
                problems.append("%s %s: %s" % (ds, d, e))
                log("%s %s 갱신 실패(이전 값 사용): %s" % (ds, "도착" if d == "ARR" else "출발", e))

    # 3) 합치기: 오늘 데이터는 너무 오래된 값이면 쓰지 않습니다.
    flights, today_at, unusable = [], [], []
    for ds in keys:
        for d in ("ARR", "DEP"):
            got = cache.get(ds, {}).get(d)
            if ds == today_ds:
                if got is None or age(got) > stale_max:
                    unusable.append("%s %s" % (ds, d)); continue
                today_at.append(got["at"])
                if got["at"] != stamp and d in todo:
                    log("%s 갱신에 실패해서 %d분 전 값을 사용합니다." % ("도착" if d == "ARR" else "출발", age(got)))
            elif got is None:
                continue
            flights += got["flights"]

    if unusable:
        save_state(state)                                                       # 호출 횟수와 보관값은 남겨 둡니다
        raise ApiError("오늘 데이터를 받지 못했습니다 (%s). 이전에 게시한 데이터를 그대로 둡니다. 마지막 오류: %s" % (", ".join(unusable), problems[-1] if problems else "없음"))

    # 조회 날짜 경계에서 같은 항공편이 두 번 들어오는 경우를 제거
    uniq = {}
    for f in flights:
        uniq[(f["dir"], f["flight"], f["sched"], f["gate"])] = f
    flights = sorted(uniq.values(), key=lambda f: (f["sched"], f["dir"]))
    oldest = min(today_at)                                                      # 일부만 갱신됐다면 가장 오래된 시각을 갱신 시각으로 표시
    payload = {
        "generatedAt": oldest[:16],
        "intervalMin": cfg.getint("schedule", "interval_min", fallback=5),
        "range": {"from": dates[0].isoformat(), "to": dates[-1].isoformat()},
        "terminal": "T2",
        "flights": flights,
    }
    src = {d.lower(): cache[today_ds][d]["at"][:16] for d in ("ARR", "DEP") if d in cache.get(today_ds, {})}
    payload["sources"] = src                                                    # 도착, 출발 데이터를 각각 언제 받았는지 (화면은 쓰지 않고, 점검용)
    wx = state.get("wxcache")
    if wx_on and wx and age(wx) <= wx_stale:
        payload["weather"] = wx["data"]                                         # 화면의 ICN Current weather 칸이 읽는 값
    write_data_js(out_path(cfg), payload)
    save_state(state)
    log("데이터 기준 시각: 도착 %s (%d분 전), 출발 %s (%d분 전)" % (cache[today_ds]["ARR"]["at"][11:16], age(cache[today_ds]["ARR"]), cache[today_ds]["DEP"]["at"][11:16], age(cache[today_ds]["DEP"])))
    if skipped:
        log("방금 받은 값이 있어서 %s 조회는 이번에 건너뜁니다. (%d초 이내)" % ("도착, 출발" if len(skipped) == 2 else ("도착" if skipped[0] == "ARR" else "출발"), fresh_sec))
    no_reg = sum(1 for f in flights if not f["reg"])
    no_gate = sum(1 for f in flights if not f["gate"])
    log("완료: T2 항공편 %d건 (등록기호 없음 %d건, 게이트 미배정 %d건), 오늘 호출 %d/%d회, 소요 %.0f초%s" % (len(flights), no_reg, no_gate, budget.calls, budget.limit, time.time() - started, " (일부 갱신 실패)" if problems else ""))
    if problems:
        print("::warning title=일부 갱신 실패::%s" % "; ".join(problems[-3:]).replace("\n", " "))     # GitHub 실행 화면에 경고로 표시 (실행은 성공 처리)
    if flights and no_reg == len(flights):
        log("경고: 등록기호가 모두 비어 있습니다. --probe 로 필드 이름을 확인해 주세요.")
    if not flights:
        log("경고: T2 항공편이 0건입니다. terminal_values 와 응답 필드를 --probe 로 확인해 주세요.")


def probe_sweep(cfg, op, today, budget):
    """한 번에 받는 건수를 바꿔 가며(10, 100, 1000) 응답 시간을 잽니다. 실패해도 다음 크기로 계속 진행합니다."""
    best = None
    for n in (10, 100, 1000):
        params = {"pageNo": 1, "numOfRows": n, "searchDate": today, "searchFrom": "0000", "searchTo": "2400"}
        poc = cfg.get("api", "passenger_or_cargo", fallback="P").strip()
        if poc:
            params["passengerOrCargo"] = poc
        t0 = time.time()
        try:
            data = call_api(cfg, op, params, budget, timeout=(45 if n == 10 else 25), retries=0)
            items, total = extract_items(data)
            print("  %4d건 요청: 성공  %5.1f초  (받은 건수 %d, 전체 %d)" % (n, time.time() - t0, len(items), total))
            best = (n, data, params)
        except (ApiError, BudgetExceeded) as e:
            print("  %4d건 요청: 실패  %5.1f초  %s" % (n, time.time() - t0, e))
    return best


def run_probe(cfg):
    state = {}
    budget = Budget(state, 60)
    today = datetime.now().strftime("%Y%m%d")
    summary = []
    for label, key in (("도착", "arrivals_op"), ("출발", "departures_op")):
        op = cfg.get("api", key)
        print("\n===== %s (%s) =====" % (label, op))
        print("응답 시간 점검 (한 번에 받는 건수를 바꿔 가며, 10건은 최대 45초, 나머지는 25초까지 기다림):")
        best = probe_sweep(cfg, op, today, budget)
        if best is None:
            print("-> 어떤 크기로도 응답을 받지 못했습니다. 분석할 데이터가 없습니다.")
            summary.append("%s: 모두 실패" % label)
            continue
        n, data, params = best
        summary.append("%s: 최대 %d건까지 성공" % (label, n))
        items, total = extract_items(data)
        print("분석에 사용한 응답: %d건 요청, 받은 건수 %d, 전체 건수(totalCount) %d" % (n, len(items), total))
        with open(os.path.join(HERE, "probe_%s.json" % ("arrivals" if key.startswith("arr") else "departures")), "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        if not items:
            continue
        try:
            print("응답 필드:", ", ".join(items[0].keys()))
            print("첫 항목 예시:")
            print(json.dumps(items[0], ensure_ascii=False, indent=2))
            print("터미널 값 분포:", dict(Counter(pick(i, "terminal") for i in items)))
            print("필드 매핑 결과(받은 %d건 중 값이 있는 건수):" % len(items))
            for name in ("flight", "gate", "terminal", "apt_code", "sched", "est", "actual", "reg", "type", "remark"):
                print("  %-9s %3d건  예: %s" % (name, sum(1 for i in items if pick(i, name)), next((pick(i, name) for i in items if pick(i, name)), "-")))
            print("현황(remark) 값 분포:", dict(Counter(pick(i, "remark") for i in items)))
            print("기종 코드 분포:", dict(Counter(pick(i, "type") for i in items).most_common(30)))
            gates = sorted(set(pick(i, "gate") for i in items if pick(i, "gate")))
            stands = sorted(set(pick(i, "stand") for i in items if pick(i, "stand")))
            print("게이트번호 값 (%d종): %s" % (len(gates), ", ".join(gates)))
            print("주기장 값 (%d종): %s" % (len(stands), ", ".join(stands)))
            diff = [(pick(i, "flight"), pick(i, "gate"), pick(i, "stand")) for i in items if pick(i, "gate") != pick(i, "stand")]
            print("게이트와 주기장이 다른 항목: %d건, 예: %s" % (len(diff), diff[:6]))
            print("게이트 없음: %d건 / 등록기호 없음: %d건" % (sum(1 for i in items if not pick(i, "gate")), sum(1 for i in items if not pick(i, "reg"))))
            now = datetime.now()

            def mins(i):
                t = parse_dt(pick(i, "est") or pick(i, "sched"))
                return None if not t else (datetime.strptime(t, "%Y-%m-%dT%H:%M") - now).total_seconds() / 60

            print("지금(%s) 기준 앞으로 남은 항공편의 게이트/주기장 배정 현황:" % now.strftime("%H:%M"))
            for lo, hi, label in ((0, 120, "0~2시간 뒤"), (120, 240, "2~4시간 뒤"), (240, 480, "4~8시간 뒤"), (480, 100000, "8시간 이후")):
                sel = [i for i in items if mins(i) is not None and lo <= mins(i) < hi]
                print("  %-10s 전체 %3d건 / 게이트 있음 %3d / 주기장 있음 %3d" % (label, len(sel), sum(1 for i in sel if pick(i, "gate")), sum(1 for i in sel if pick(i, "stand"))))
            tomorrow = (datetime.now() + timedelta(days=1)).strftime("%Y%m%d")
            items2, total2 = extract_items(call_api(cfg, op, dict(params, searchDate=tomorrow), budget))
            print("내일(%s): 전체 %d건 / 게이트 있음 %d / 주기장 있음 %d" % (tomorrow, len(items2), sum(1 for i in items2 if pick(i, "gate")), sum(1 for i in items2 if pick(i, "stand"))))
            # 시간대를 좁혀서 받으면 건수와 응답 시간이 줄어드는지 시험합니다. (지금 1시간 전 ~ 3시간 뒤)
            nn = datetime.now(); cur = nn.hour * 60 + nn.minute
            hhmm = lambda mm: "2400" if mm >= 1440 else "%02d%02d" % (mm // 60, mm % 60)
            win = dict(params, searchFrom=hhmm(max(0, cur - 60)), searchTo=hhmm(min(1440, cur + 180)))
            t1 = time.time()
            items3, total3 = extract_items(call_api(cfg, op, win, budget, retries=0))
            print("시간대 좁혀 받기(%s~%s): %d건 (하루 전체 %d건), 응답 시간 %.1f초" % (win["searchFrom"], win["searchTo"], len(items3), len(items), time.time() - t1))
        except (ApiError, BudgetExceeded) as e:
            print("추가 시험 중 실패: %s" % e)
    print("\n===== 날씨(METAR) 시험 =====")
    try:
        w = fetch_weather(cfg)
        print("관측 %s KST / 바람 %s kt (돌풍 %s) / 시정 %s m / 운고 %s ft / 현상 %s" % (w["obs"].replace("T", " "), w["wspd"], w["wgst"], w["visM"], w["cigFt"], " ".join(w["wx"]) or "없음"))
        print("원문:", w["raw"])
    except (ApiError, OSError, ValueError) as e:
        print("실패: %s" % e)
    print("\n===== 진단 요약 =====")
    for x in summary:
        print(" ", x)
    if all("모두 실패" in x for x in summary):
        print("-> 출발과 도착 모두 응답이 없습니다. 공공데이터 서버가 느리거나, GitHub 서버에서의 접속이 막혀 있을 수 있습니다.")
        print("   내 PC 브라우저에서 같은 주소(건수 10건)를 열어 응답 시간을 비교해 보세요.")
    elif any("모두 실패" in x for x in summary):
        print("-> 한쪽 조회만 응답이 없습니다. 해당 조회가 느린 것입니다.")
    elif any("최대 1000건" not in x for x in summary):
        print("-> 건수를 줄이면 응답이 옵니다. config 의 rows_per_page 를 줄이는 방법을 검토할 수 있습니다.")
    else:
        print("-> 1000건 요청도 성공했습니다. 위의 응답 시간이 20초 안쪽인지 확인하세요.")
    print("\n저장된 파일: probe_arrivals.json, probe_departures.json (인증키는 들어 있지 않습니다)")


def run_demo(cfg):
    now = datetime.now().replace(second=0, microsecond=0)
    base = now - timedelta(minutes=now.minute % 5)
    cities = [("NRT", "도쿄 나리타"), ("KIX", "오사카 간사이"), ("BKK", "방콕"), ("SIN", "싱가포르"), ("ATL", "애틀랜타"), ("HKG", "홍콩")]
    flights = []
    for i, gate in enumerate(range(231, 243)):
        arr = base + timedelta(minutes=-170 + i * 22)
        dep = arr + timedelta(minutes=75 + (i % 4) * 25)
        code, name = cities[i % len(cities)]
        reg, typ = "HL7%03d" % (500 + i), ("A350-900" if i % 2 == 0 else "B787-9")
        fmt = lambda t: t.strftime("%Y-%m-%dT%H:%M")
        a_est = arr + timedelta(minutes=20) if i % 5 == 0 else None
        d_est = dep + timedelta(minutes=20) if i % 5 == 0 else None
        a_eff, d_eff = (a_est or arr), (d_est or dep)
        flights.append({"dir": "ARR", "flight": "KE%d" % (200 + i), "reg": reg, "type": typ, "gate": str(gate), "apt": code, "aptName": name,
                        "sched": fmt(arr), "est": fmt(a_est) if a_est else None, "actual": fmt(a_eff) if a_eff <= now else None})
        flights.append({"dir": "DEP", "flight": "KE%d" % (201 + i), "reg": reg, "type": typ, "gate": str(gate), "apt": code, "aptName": name,
                        "sched": fmt(dep), "est": fmt(d_est) if d_est else None, "actual": fmt(d_eff) if d_eff <= now else None})
    today = now.date()
    payload = {
        "generatedAt": now.strftime("%Y-%m-%dT%H:%M"),
        "intervalMin": cfg.getint("schedule", "interval_min", fallback=5),
        "range": {"from": (today - timedelta(days=1)).isoformat(), "to": (today + timedelta(days=1)).isoformat()},
        "terminal": "T2", "flights": flights,
    }
    write_data_js(out_path(cfg), payload)
    log("샘플 data.js 를 만들었습니다: %s (항공편 %d건)" % (out_path(cfg), len(flights)))


def main():
    ap = argparse.ArgumentParser(description="ICN CONNECT 데이터 갱신")
    ap.add_argument("--probe", action="store_true", help="API 응답 필드 확인")
    ap.add_argument("--demo", action="store_true", help="샘플 data.js 생성")
    ap.add_argument("--config", default=os.path.join(HERE, "config.ini"), help="설정 파일 경로")
    args = ap.parse_args()
    cfg = load_config(args.config)
    tzname = cfg.get("schedule", "timezone", fallback="").strip()      # 서버가 UTC 인 경우(GitHub 등) 한국 시각으로 맞춤
    if tzname and hasattr(time, "tzset"):
        os.environ["TZ"] = tzname
        time.tzset()
    try:
        if args.probe:
            run_probe(cfg)
        elif args.demo:
            run_demo(cfg)
        else:
            run_sync(cfg)
    except (ApiError, BudgetExceeded) as e:
        log("실패: %s" % e)
        sys.exit(1)
    except OSError as e:
        log("파일 또는 네트워크 오류: %s" % e)
        sys.exit(1)
    except Exception as e:                                                      # 예상하지 못한 오류: 원인을 요약에 남기고 실패 처리
        import traceback
        log("예상하지 못한 오류: %s: %s" % (type(e).__name__, e))
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
