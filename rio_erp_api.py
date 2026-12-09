import re
"""
rio_erp_api.py — RIO PRINT MEDIA ERP v2.0
FastAPI backend replacing the PowerShell script.
Data stored in MongoDB Atlas.

Run locally:
    uvicorn rio_erp_api:app --host 0.0.0.0 --port 8001 --reload

Deploy on Render.com:
    Start command: uvicorn rio_erp_api:app --host 0.0.0.0 --port 8001
"""

import os, re, bcrypt, sys, secrets
import httpx
from contextlib import asynccontextmanager
from datetime import datetime, date, timedelta
from typing import Optional, Any

from fastapi import FastAPI, Request, Query, Header
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel
from fastapi.responses import JSONResponse, HTMLResponse, FileResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from pymongo import MongoClient, ASCENDING, DESCENDING
from pymongo.collection import Collection
from bson import ObjectId
from dotenv import load_dotenv

# Use logging so uvicorn captures and displays output properly
import logging
import logging.handlers
import pathlib

# ── Logging setup ────────────────────────────────────────────────
# Windows (local run): writes to C:\Rio\Logs\rio_app.log
# Render / Linux:      stdout only (visible in Render → Logs tab)
import platform as _platform

_fmt = logging.Formatter("%(asctime)s | %(levelname)-5s | %(message)s",
                          datefmt="%Y-%m-%d %H:%M:%S")

# Set up "rio_erp_api" logger cleanly — don't use basicConfig (conflicts with uvicorn)
logger = logging.getLogger("rio_erp_api")
logger.setLevel(logging.DEBUG)
logger.propagate = False   # prevent double-logging via root logger

# Always add stdout handler
_sh = logging.StreamHandler()
_sh.setFormatter(_fmt)
if not logger.handlers:    # avoid adding duplicate handlers on reload
    logger.addHandler(_sh)

# File handler — try C:\Rio\Logs on Windows, fallback to script directory
_LOG_FILE = None
_log_candidates = []
if _platform.system() == "Windows":
    _log_candidates = [
        pathlib.Path(r"C:\Rio\Logs"),
        pathlib.Path(os.path.dirname(os.path.abspath(__file__))) / "logs",
        pathlib.Path.cwd() / "logs",
    ]
else:
    # On Linux/Render: no file needed (use Render Logs tab)
    _log_candidates = []

for _log_candidate_dir in _log_candidates:
    try:
        _log_candidate_dir.mkdir(parents=True, exist_ok=True)
        _test = _log_candidate_dir / ".write_test"
        _test.touch(); _test.unlink()
        _LOG_FILE = _log_candidate_dir / "rio_app.log"
        _fh = logging.handlers.RotatingFileHandler(
            _LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=2, encoding="utf-8"
        )
        _fh.setFormatter(_fmt)
        logger.addHandler(_fh)
        logger.info("=== RIO — Log file: %s ===", _LOG_FILE)
        break
    except Exception as _log_ex:
        logger.debug("Log dir %s not writable: %s", _log_candidate_dir, _log_ex)

if not _LOG_FILE:
    if _platform.system() == "Windows":
        logger.warning("Could not create log file — check C:\\Rio\\Logs permissions")
    else:
        logger.info("=== RIO PRINT MEDIA ERP v2.0 — Render — check Logs tab ===")

load_dotenv(override=False)  # Never override Render environment variables

# ─────────────────────────────────────────────
#  CONFIG
# ─────────────────────────────────────────────
MONGO_URI  = os.environ.get("MONGO_URI", "mongodb+srv://rioprintmediaa_db_Mani:Nannavinam%401212@rioprintmedia.6e7l1ak.mongodb.net/?appName=RIOPRINTMEDIA")
MONGO_DB   = os.environ.get("MONGO_DB",  "RioPrintMedia")
# Rainbow's database name is now configurable (was hardcoded as "RainbowUmbrellas"
# further down in the file), so a test deployment can isolate Rainbow's data too
# via MONGO_DB_RAINBOW, the same way MONGO_DB isolates Rio's. Defaults to the
# existing production database name if unset, so production is unaffected.
MONGO_DB_RAINBOW = os.environ.get("MONGO_DB_RAINBOW", "RainbowUmbrellas")
HTML_FILE  = os.environ.get("HTML_FILE", "RIO_PRINT_MEDIA_ERP.html")

# ── Startup diagnostics ──
logger.info("=" * 60)
logger.info("RIO PRINT MEDIA ERP v2.0 — STARTING UP")
logger.info(f"MONGO_DB  = {MONGO_DB}")
logger.info(f"MONGO_DB_RAINBOW = {MONGO_DB_RAINBOW}")
if MONGO_URI:
    _safe = re.sub(r':(.*?)@', ':***@', MONGO_URI)
    logger.info(f"MONGO_URI = SET → {_safe[:70]}")
else:
    logger.error("MONGO_URI = NOT SET — add it in Render Environment Variables!")
logger.info("=" * 60)

# ─────────────────────────────────────────────
#  DB
# ─────────────────────────────────────────────
_client: MongoClient = None
_db = None

def _ensure_db_blocking() -> bool:
    """Connect to MongoDB if not already connected. Returns True if connected."""
    global _client, _db
    if _db is not None:
        try:
            _client.admin.command("ping")
            return True
        except Exception:
            _client = None
            _db = None
    if not MONGO_URI:
        logger.error("MONGO_URI not set — cannot connect to MongoDB")
        return False
    try:
        _client = MongoClient(
            MONGO_URI,
            serverSelectionTimeoutMS=8000,
            connectTimeoutMS=8000,
            socketTimeoutMS=15000,
        )
        _client.admin.command("ping")
        _db = _client[MONGO_DB]
        logger.info("MongoClient created, pinging Atlas...")
        # Create indexes
        try:
            _db["sales_records"].create_index([("SNo", DESCENDING)])
            _db["daily_expenses"].create_index([("ExpDate", DESCENDING)])
            _db["sales_invoices"].create_index([("InvoiceDate", DESCENDING)])
            _db["quotations"].create_index([("QuotationDate", DESCENDING)])
            _db["attendance"].create_index([("name", ASCENDING), ("date", ASCENDING)], unique=True)
            logger.info("Indexes created")
        except Exception:
            pass
        ensure_default_users()
        ensure_default_debt_loan_auth()
        return True
    except Exception as e:
        logger.error(f"MongoDB connection failed: {e}")
        _client = None
        _db = None
        return False

async def ensure_db() -> bool:
    """
    Async-safe wrapper around the blocking MongoDB connection check.
    Runs the actual pymongo calls in a worker thread so a slow/unresponsive
    Atlas connection never freezes the asyncio event loop (which would make
    the ENTIRE server unresponsive to all users, not just this request).
    """
    return await run_in_threadpool(_ensure_db_blocking)

def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()

def verify_password(plain: str, hashed: str) -> bool:
    try:
        return bcrypt.checkpw(plain.encode(), hashed.encode())
    except Exception:
        return False


def get_client_ip(request) -> str:
    """The real client IP, not the load balancer's. Render (like most
    hosting platforms) sits the app behind a proxy, so request.client.host
    would just show the proxy's own address - the actual visitor IP is in
    the X-Forwarded-For header instead, which can be a comma-separated
    chain if there are multiple proxies (the first entry is the original
    client)."""
    forwarded = request.headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def parse_user_agent(ua: str) -> dict:
    """Basic OS/browser identification from the User-Agent string - not a
    real device/computer name. Browsers deliberately don't expose the
    actual hostname of the machine to web pages (that would be a
    fingerprinting/privacy risk), so 'machine name' in the login log
    means 'OS + browser', the closest equivalent actually available."""
    ua = ua or ""
    if "Windows" in ua:
        os_name = "Windows"
    elif "Mac OS" in ua or "Macintosh" in ua:
        os_name = "macOS"
    elif "Android" in ua:
        os_name = "Android"
    elif "iPhone" in ua or "iPad" in ua:
        os_name = "iOS"
    elif "Linux" in ua:
        os_name = "Linux"
    else:
        os_name = "Unknown OS"

    if "Edg/" in ua:
        browser = "Edge"
    elif "Chrome/" in ua and "Chromium" not in ua:
        browser = "Chrome"
    elif "Firefox/" in ua:
        browser = "Firefox"
    elif "Safari/" in ua and "Chrome" not in ua:
        browser = "Safari"
    else:
        browser = "Unknown browser"

    return {"os": os_name, "browser": browser}


async def get_ip_geolocation(ip: str) -> dict:
    """City/region/country from a free IP-geolocation lookup - this is
    approximate (based on which ISP block the IP belongs to), not exact
    GPS location, and won't resolve for local/private IPs (e.g. testing
    on localhost). Short timeout so a slow/unreachable lookup never
    delays the actual login - falls back to 'Unknown' if it fails."""
    if not ip or ip in ("unknown", "127.0.0.1", "localhost") or ip.startswith(("10.", "192.168.", "172.")):
        return {"city": "Unknown", "region": "Unknown", "country": "Unknown"}
    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            resp = await client.get(f"http://ip-api.com/json/{ip}?fields=status,city,regionName,country")
            data = resp.json()
            if data.get("status") == "success":
                return {"city": data.get("city", "Unknown"), "region": data.get("regionName", "Unknown"), "country": data.get("country", "Unknown")}
    except Exception:
        pass
    return {"city": "Unknown", "region": "Unknown", "country": "Unknown"}

def ensure_default_users():
    """Always ensure admin user exists."""
    try:
        existing = col("rio_users").find_one({"username": "admin"})
        if not existing:
            col("rio_users").insert_one({
                "username": "admin",
                "password": hash_password("rio@admin"),
                "role": "admin",
                "name": "Administrator",
                "scope": "all"
            })
            logger.info("Admin user created: username=admin password=rio@admin")
        else:
            update_fields = {}
            if existing.get("role") != "admin":
                update_fields["role"] = "admin"
            if "scope" not in existing:
                update_fields["scope"] = "all"
            if update_fields:
                col("rio_users").update_one({"username": "admin"}, {"$set": update_fields})
    except Exception as e:
        logger.error(f"ensure_default_users error: {e}")


def ensure_default_debt_loan_auth():
    """Debt & Loan has its own, separate login - independent of the main
    rio_users accounts, by explicit request. Single-user tool, so this
    just ensures one set of credentials exists (auto-created on first
    run), the same way ensure_default_users seeds the main admin account."""
    try:
        existing = col("debt_loan_auth").find_one({"username": "admin"})
        if not existing:
            col("debt_loan_auth").insert_one({
                "username": "admin",
                "password": hash_password("debtloan@123"),
            })
            logger.info("Debt & Loan account created: username=admin password=debtloan@123")
    except Exception as e:
        logger.error(f"ensure_default_debt_loan_auth error: {e}")


def get_db():
    return _db

from contextvars import ContextVar
COMPANY_DBS = {"rio": MONGO_DB, "rainbow": MONGO_DB_RAINBOW}
_company_ctx: ContextVar[str] = ContextVar("company", default="rio")

def col(name: str) -> Collection:
    company = _company_ctx.get()
    if _client and company == "rainbow":
        return _client[MONGO_DB_RAINBOW][name]
    return _db[name]

def shared_col(name: str) -> Collection:
    """Always uses RioPrintMedia — for shared data like customers."""
    return _db[name]

# ─────────────────────────────────────────────
#  HELPERS
# ─────────────────────────────────────────────
def clean(doc: dict) -> dict:
    """Remove MongoDB _id and convert ObjectId."""
    if doc is None:
        return None
    doc.pop("_id", None)
    return doc

def clean_list(docs) -> list:
    return [clean(d) for d in docs]

def to_float(v, default=None):
    if v is None or v == "":
        return default
    try:
        return float(v)
    except:
        return default

def to_int(v, default=None):
    if v is None or v == "":
        return default
    try:
        return int(v)
    except:
        return default

def fy_from_date(d: str) -> str:
    """Return FY string like '2024-25' from a date string."""
    try:
        dt = datetime.strptime(d[:10], "%Y-%m-%d")
        m, y = dt.month, dt.year
        if m >= 4:
            return f"{y}-{str(y+1)[-2:]}"
        else:
            return f"{y-1}-{str(y)[-2:]}"
    except:
        return ""

def current_fy() -> str:
    return fy_from_date(datetime.now().strftime("%Y-%m-%d"))

def fy_range(fy: str):
    """Return (from_date, to_date) strings for a FY like '2024-25'."""
    try:
        y = int(fy.split("-")[0])
        return f"{y}-04-01", f"{y+1}-03-31"
    except:
        return None, None


# ── The link between a sales entry and its invoice ─────────────────────────────────────────────
# A sales entry carries InvoiceNo (shown in the list) and, since v276, InvoiceId (exact). Invoice numbers restart every financial year, so a link
# made of the number alone can mean two different invoices: the exact Id is used whenever it exists.
def err2(msg, code=400, **extra):
    return JSONResponse(content={"error": msg, **extra}, status_code=code)


def _inv_fy(inv):
    return (inv or {}).get("FY") or fy_from_date(((inv or {}).get("InvoiceDate") or "")[:10])


def _sale_fy(sale):
    d = ((sale or {}).get("OrderDate") or "")[:10]
    return fy_from_date(d) if d else ""


def _linked_invoice(sale):
    """The invoice a sales entry is linked to, if it still exists (else None).
    A link that carries the invoice Id is exact. An older link has only the number: the invoice of the sale's own financial year is preferred,
    otherwise the newest invoice with that number."""
    proj = {"_id": 0, "Id": 1, "InvoiceNo": 1, "InvoiceDate": 1, "FY": 1, "Status": 1, "CustomerName": 1}
    iid = to_int((sale or {}).get("InvoiceId"), 0)
    if iid:
        return col("sales_invoices").find_one({"Id": iid}, proj)           # gone (deleted) -> None: the sale can be invoiced again
    no = ((sale or {}).get("InvoiceNo") or "").strip()
    if not no:
        return None
    cands = list(col("sales_invoices").find({"InvoiceNo": no}, proj))
    if not cands:
        return None
    sfy = _sale_fy(sale)
    pick = [c for c in cands if _inv_fy(c) == sfy] or cands
    return sorted(pick, key=lambda c: c.get("Id") or 0)[-1]


def _number_shared(inv):
    """Another LIVE invoice of the same financial year has the same number (a duplicate)."""
    fy = _inv_fy(inv)
    for x in col("sales_invoices").find({"InvoiceNo": inv.get("InvoiceNo", ""), "Status": {"$ne": "Cancelled"}}, {"_id": 0, "Id": 1, "FY": 1, "InvoiceDate": 1}):
        if x.get("Id") != inv.get("Id") and _inv_fy(x) == fy:
            return True
    return False


def _sales_of_invoice(inv, shared):
    """The sales entries that were made into this invoice: by the exact Id; and the older number-only links of the SAME financial year
    (not when another live invoice has the same number - then nobody can tell which sale belongs to which)."""
    out = [r.get("SNo") for r in col("sales_records").find({"InvoiceId": inv.get("Id")}, {"_id": 0, "SNo": 1})]
    if not shared:
        fy = _inv_fy(inv)
        for r in col("sales_records").find({"InvoiceNo": inv.get("InvoiceNo", "")}, {"_id": 0, "SNo": 1, "InvoiceId": 1, "OrderDate": 1}):
            if not to_int(r.get("InvoiceId"), 0) and (not r.get("OrderDate") or _sale_fy(r) == fy):
                out.append(r.get("SNo"))
    return sorted({x for x in out if x is not None})


def _release_sales(snos):
    for n in snos:
        col("sales_records").update_one({"SNo": n}, {"$set": {"InvoiceNo": "", "InvoiceId": 0}})

def next_invoice_no(inv_type: str, fy: str) -> str:
    fy_from, fy_to = fy_range(fy)
    company = _company_ctx.get()
    is_rb = (company == "rainbow")
    if inv_type == "GST":
        pfx = "RU" if is_rb else "R"
        rgx = r"^RU\d" if is_rb else r"^R\d"
        skip = 2 if is_rb else 1
        pipeline = [
            {"$match": {
                "InvoiceNo": {"$regex": rgx},
                "$or": [{"FY": fy}, {"$and": [{"FY": None}, {"InvoiceDate": {"$gte": fy_from, "$lte": fy_to}}]}]
            }},
            {"$project": {"num": {"$toInt": {"$substr": ["$InvoiceNo", skip, 10]}}}},
            {"$group": {"_id": None, "max": {"$max": "$num"}}}
        ]
        res = list(col("sales_invoices").aggregate(pipeline))
        n = (res[0]["max"] if res else 0) + 1
        return f"{pfx}{n:02d}"
    else:
        pfx2 = "RUN" if is_rb else "RN"
        rgx2 = r"^RUN" if is_rb else r"^RN"
        skip2 = 3 if is_rb else 2
        pipeline = [
            {"$match": {
                "InvoiceNo": {"$regex": rgx2},
                "$or": [{"FY": fy}, {"$and": [{"FY": None}, {"InvoiceDate": {"$gte": fy_from, "$lte": fy_to}}]}]
            }},
            {"$project": {"num": {"$toInt": {"$substr": ["$InvoiceNo", skip2, 10]}}}},
            {"$group": {"_id": None, "max": {"$max": "$num"}}}
        ]
        res = list(col("sales_invoices").aggregate(pipeline))
        n = (res[0]["max"] if res else 0) + 1
        return f"{pfx2}{n:02d}"

def next_quotation_no(q_type: str, fy: str) -> str:
    fy_from, fy_to = fy_range(fy)
    if q_type == "GST":
        pipeline = [
            {"$match": {"QuotationNo": {"$regex": r"^Q\d"}, "QuotationDate": {"$gte": fy_from, "$lte": fy_to}}},
            {"$project": {"num": {"$toInt": {"$substr": ["$QuotationNo", 1, 10]}}}},
            {"$group": {"_id": None, "max": {"$max": "$num"}}}
        ]
        res = list(col("quotations").aggregate(pipeline))
        n = (res[0]["max"] if res else 0) + 1
        return f"Q{n:02d}"
    else:
        pipeline = [
            {"$match": {"QuotationNo": {"$regex": r"^QN"}, "QuotationDate": {"$gte": fy_from, "$lte": fy_to}}},
            {"$project": {"num": {"$toInt": {"$substr": ["$QuotationNo", 2, 10]}}}},
            {"$group": {"_id": None, "max": {"$max": "$num"}}}
        ]
        res = list(col("quotations").aggregate(pipeline))
        n = (res[0]["max"] if res else 0) + 1
        return f"QN{n:02d}"

def next_product_code() -> str:
    pipeline = [
        {"$match": {"Code": {"$regex": r"^P"}}},
        {"$project": {"num": {"$toInt": {"$substr": ["$Code", 1, 10]}}}},
        {"$group": {"_id": None, "max": {"$max": "$num"}}}
    ]
    res = list(col("products").aggregate(pipeline))
    n = (res[0]["max"] if res else 0) + 1
    return f"P{n:03d}"

def next_id(collection_name: str, field: str = "Id") -> int:
    """Atomic ID generation using a counters collection.
    The counter is looked up BY ITS _id (the collection name), but backup files carry no _id: after a restore the counters are gone. A counter that
    does not exist therefore starts AFTER the highest number that already exists in the collection - never at 1 (that would hand out a number that is taken)."""
    cnt = _db["_counters"]
    result = cnt.find_one_and_update({"_id": collection_name}, {"$inc": {"seq": 1}}, return_document=True)
    if result is None:
        res = list(_db[collection_name].aggregate([{"$group": {"_id": None, "max": {"$max": f"${field}"}}}]))
        mx = to_int(res[0]["max"], 0) if res and res[0].get("max") is not None else 0
        cnt.update_one({"_id": collection_name}, {"$setOnInsert": {"seq": mx}}, upsert=True)      # atomic and harmless if two requests get here together
        result = cnt.find_one_and_update({"_id": collection_name}, {"$inc": {"seq": 1}}, return_document=True)
    return result["seq"]


def raise_counters_to_data():
    """A counter must never be BEHIND the data (an earlier restore, or a counter that started at 1, can leave it low): raise it to the highest existing number.
    Never lowers a counter. Runs at every start."""
    try:
        for d in list(_db["_counters"].find({}, {"_id": 1, "seq": 1})):
            c = d.get("_id")
            if not isinstance(c, str):
                continue                                           # the id-less documents a restore leaves behind
            field = "SNo" if c == "sales_records" else "Id"
            res = list(_db[c].aggregate([{"$group": {"_id": None, "max": {"$max": f"${field}"}}}]))
            mx = to_int(res[0]["max"], 0) if res and res[0].get("max") is not None else 0
            if mx and mx > (to_int(d.get("seq"), 0) or 0):
                _db["_counters"].update_one({"_id": c, "seq": {"$lt": mx}}, {"$set": {"seq": mx}})     # only if it is still behind (safe with two requests)
                logger.warning(f"counter '{c}' was behind the data ({d.get('seq')} < {mx}): raised")
    except Exception as e:
        logger.warning(f"raise_counters_to_data error (non-fatal): {e}")


def reseed_counters():
    """After a restore: rebuild ALL number counters from the data (the backup file has none that can be used, see next_id)."""
    try:
        names = _db.list_collection_names()
        _db["_counters"].delete_many({})
        for c in names:
            if c.startswith("_") or c.startswith("system."):
                continue
            field = "SNo" if c == "sales_records" else "Id"
            res = list(_db[c].aggregate([{"$group": {"_id": None, "max": {"$max": f"${field}"}}}]))
            if res and res[0].get("max") is not None:
                _db["_counters"].update_one({"_id": c}, {"$set": {"seq": to_int(res[0]["max"], 0) or 0}}, upsert=True)
    except Exception as e:
        logger.warning(f"reseed_counters error (non-fatal): {e}")

async def require_db():
    """Call at the start of every endpoint to ensure DB is ready."""
    if not await ensure_db():
        raise Exception("Database not connected")

def init_indexes():
    """Create indexes for fast queries."""
    try:
        _db["sales_records"].create_index([("SNo", DESCENDING)])
        _db["daily_expenses"].create_index([("ExpDate", DESCENDING)])
        _db["sales_invoices"].create_index([("InvoiceDate", DESCENDING)])
        _db["quotations"].create_index([("QuotationDate", DESCENDING)])
        logger.info("Indexes created")
    except Exception as e:
        logger.warning(f"Index creation (non-fatal): {e}")

def init_counters():
    """Seed counters from current max IDs in each collection."""
    collections = [
        ("sales_records", "SNo"), ("daily_expenses", "Id"),
        ("notes", "Id"), ("followups", "Id"), ("rio_clients", "Id"),
        ("expense_categories", "Id"), ("jobs", "Id"), ("account_balances", "Id"),
        ("account_ledger", "Id"), ("products", "Id"), ("sales_invoices", "Id"),
        ("quotations", "Id"),
    ]
    for coll_name, field in collections:
        existing = _db["_counters"].find_one({"_id": coll_name})
        if not existing:
            pipeline = [{"$group": {"_id": None, "max": {"$max": f"${field}"}}}]
            res = list(_db[coll_name].aggregate(pipeline))
            max_val = to_int(res[0]["max"]) if res and res[0].get("max") is not None else 0
            _db["_counters"].update_one(
                {"_id": coll_name},
                {"$setOnInsert": {"seq": max_val}},
                upsert=True
            )

def set_sales_ledger_credits(sno: int, customer: str, job_name: str, payments: list):
    """Delete old ledger entries for a sales record and recreate them.
    After recreating, recalculate running balances for all affected accounts."""
    col("account_ledger").delete_many({"SalesRef": sno})
    affected = set()  # track which (account, fy) pairs need rebalancing
    for pay in payments:
        amt  = to_float(pay.get("Amt"))
        dt   = (pay.get("Date") or "").strip()
        mode = (pay.get("Mode") or "").strip()
        if not amt or amt <= 0 or not dt:
            continue
        acct_map = {
            "KVB MOM":     "KVB MOM",
            "KVB Mani":    "KVB Mani",
            "Indian Bank": "Indian Bank",
            "Cash":        "Cash Balance",
        }
        acct = acct_map.get(mode)
        if not acct:
            continue
        fy = fy_from_date(dt)
        if not fy:
            continue
        jn_str = f" — {job_name}" if job_name else ""
        desc = f"Sales: {customer}{jn_str}"
        col("account_ledger").insert_one({
            "Id": next_id("account_ledger"), "AccountName": acct, "EntryDate": dt,
            "Description": desc, "CreditAmt": amt, "DebitAmt": 0,
            "Balance": 0, "EntryType": "Credit", "FY": fy,
            "ExpenseRef": None, "SalesRef": sno
        })
        affected.add((acct, fy))
    # Recalculate running balances for all affected accounts
    for acct, fy in affected:
        recalc_ledger_balances(acct, fy)

def recalc_ledger_balances(account_name: str, fy: str):
    """
    Recalculate running balances for all entries of an account in a given FY,
    sorted by EntryDate then Id. Called after any edit or delete of a ledger entry
    to ensure the Balance column stays accurate throughout.
    """
    entries = list(col("account_ledger").find(
        {"AccountName": account_name, "FY": fy},
        sort=[("EntryDate", ASCENDING), ("Id", ASCENDING)]
    ))
    if not entries:
        return
    running = 0.0
    for entry in entries:
        running += to_float(entry.get("CreditAmt", 0))
        running -= to_float(entry.get("DebitAmt", 0))
        col("account_ledger").update_one(
            {"_id": entry["_id"]},
            {"$set": {"Balance": round(running, 2)}}
        )

# ─────────────────────────────────────────────
#  APP STARTUP
# ─────────────────────────────────────────────
_db_connected = False  # track real connection state

def _mongo_tls(uri):
    """Atlas (mongodb+srv) needs TLS; a MongoDB running on this same PC normally does not.
    Set MONGO_TLS=0 or MONGO_TLS=1 in .env to force either way."""
    forced = os.environ.get("MONGO_TLS")
    if forced is not None and forced.strip() != "":
        return forced.strip().lower() not in ("0", "false", "no", "off")
    return not re.match(r"mongodb://(?:[^@/]*@)?(?:localhost|127\.0\.0\.1|\[::1\])(?::\d+)?(?:[/?]|$)", uri or "", re.I)

def _connect_mongo():
    """Attempt MongoDB connection. Returns True on success, False on failure."""
    global _client, _db, _db_connected
    if not MONGO_URI:
        logger.error("=" * 60)
        logger.error("MONGO_URI IS NOT SET!")
        logger.error("Go to Render → your service → Environment → Add:")
        logger.error("  MONGO_URI = mongodb+srv://user:pass@cluster...")
        logger.error("  MONGO_DB  = RioPrintMedia")
        logger.error("Then click Save and Manual Deploy")
        logger.error("=" * 60)
        _db_connected = False
        return False
    # Mask password for safe logging
    safe_uri = re.sub(r':(.*?)@', ':***@', MONGO_URI) if MONGO_URI else MONGO_URI
    _use_tls = _mongo_tls(MONGO_URI)
    logger.info(f"Connecting to MongoDB ({'with TLS' if _use_tls else 'no TLS, local'})...")
    logger.info(f"URI: {safe_uri}")
    logger.info(f"DB:  {MONGO_DB}")
    try:
        _client = MongoClient(
            MONGO_URI,
            serverSelectionTimeoutMS=25000,
            connectTimeoutMS=25000,
            socketTimeoutMS=30000,
            tls=_use_tls,
            retryWrites=True,
        )
        logger.info("MongoClient created, pinging MongoDB...")
        _client.admin.command("ping")
        _db = _client[MONGO_DB]
        _db_connected = True
        logger.info(f"✓ MongoDB connected: {MONGO_DB}")
        return True
    except Exception as e:
        _db_connected = False
        err_str = str(e)
        logger.error(f"✗ MongoDB connection FAILED: {err_str}")
        if "Authentication failed" in err_str or "auth" in err_str.lower():
            logger.error("→ CHECK: Username and password in MONGO_URI")
            logger.error("→ Special chars in password must be URL-encoded (@ = %40)")
        elif "network" in err_str.lower() or "timeout" in err_str.lower() or "timed out" in err_str.lower():
            logger.error("→ CHECK: MongoDB Atlas Network Access")
            logger.error("→ Go to Atlas → Network Access → Add IP: 0.0.0.0/0 (Allow All)")
            logger.error("→ Render uses dynamic IPs, so 0.0.0.0/0 is required")
        elif "SSL" in err_str or "TLS" in err_str:
            logger.error("→ SSL/TLS error — check Atlas cluster TLS settings")
        logger.error(f"→ URI used (masked): {safe_uri[:60]}...")
        return False

@asynccontextmanager
async def lifespan(app: FastAPI):
    # DO NOT raise — keep server alive even if DB is temporarily down.
    # Render cold starts can be slow; server retries on first real request.
    connected = _connect_mongo()
    if connected:
        try:
            init_indexes()
            logger.info("Indexes ready")
        except Exception as e:
            logger.warning(f"init_indexes error (non-fatal): {e}")
        try:
            init_counters()
            logger.info("Counters initialised")
        except Exception as e:
            logger.warning(f"init_counters error (non-fatal): {e}")
        raise_counters_to_data()
        try:
            ensure_default_users()
            logger.info("Users ready")
        except Exception as e:
            logger.warning(f"ensure_default_users error (non-fatal): {e}")
        try:
            ensure_default_debt_loan_auth()
            logger.info("Debt & Loan auth ready")
        except Exception as e:
            logger.warning(f"ensure_default_debt_loan_auth error (non-fatal): {e}")
        try:
            n_dup = auto_merge_empty_duplicate_customers()
            if n_dup:
                logger.info(f"Duplicate customers cleaned up: {n_dup} empty look-alike record(s) merged")
        except Exception as e:
            logger.warning(f"auto_merge_empty_duplicate_customers error (non-fatal): {e}")
    else:
        logger.warning("Server started WITHOUT DB — will retry on first request")
    yield
    if _client:
        _client.close()
        logger.info("MongoDB connection closed")

app = FastAPI(title="RIO PRINT MEDIA ERP v3.0", lifespan=lifespan)

# ── Build/version marker ─────────────────────────────────────────
# Bump this string every time this file is packaged, so it's possible
# to confirm from the browser console (fetch('/api/version')) exactly
# which build is actually running on the live server — instead of
# guessing from behavior when something looks stale or cached.
BUILD_VERSION = "v95-2026-07-03"

@app.get("/api/version")
async def get_version():
    # api_level / api_build let the page check it is talking to a server new enough for it (see rioCheckServerLevel)
    return {"build": BUILD_VERSION, "mobile_toggle_route": True, "api_level": API_LEVEL, "api_build": API_BUILD}


@app.get("/api/backup-status")
async def backup_status():
    """How old is the newest backup? (read by the Dashboard status bar). Only the local PC version has backup_json.py's state file."""
    import json as _json, time as _time
    try:
        st_file = pathlib.Path(__file__).resolve().parent / "logs" / "backup_state.json"
        if not st_file.is_file():
            return {"available": False}
        st = _json.loads(st_file.read_text(encoding="utf-8"))
        taken = float(st.get("takenTs") or 0)
        checked = float(st.get("checkedTs") or 0)
        last = max(taken, checked)          # a check that found no change also counts: the backup job ran and the data is safe
        if not last:
            return {"available": True, "age_minutes": None}
        return {"available": True, "age_minutes": int((_time.time() - last) // 60), "last_saved_minutes": int((_time.time() - taken) // 60) if taken else None}
    except Exception as e:
        return {"available": False, "error": str(e)[:100]}

_BACKUP_NOW = {"ts": 0.0}

@app.post("/api/backup-now")
async def backup_now(request: Request):
    """v366: the Dashboard 'Backup now' button (emergency). Starts a LOCAL backup (compares with the last backup first: a new file in DB_Backup only when something changed) and the GOOGLE DRIVE upload at the same time.
    Only the local PC version has backup_json.py; on the web version this answers 'not available'."""
    _g = await admin_guard(request)
    if _g: return _g
    import subprocess as _sp, time as _time, sys as _sys
    here = pathlib.Path(__file__).resolve().parent
    if not (here / "backup_json.py").is_file():
        return err("Backup now is only available on the local PC version.", 400)
    now = _time.time()
    if now - _BACKUP_NOW["ts"] < 20:
        return {"success": True, "started": False, "message": "A backup was just started - please wait a moment.", "startedAt": _BACKUP_NOW["ts"]}
    _BACKUP_NOW["ts"] = now
    flags = getattr(_sp, "CREATE_NO_WINDOW", 0)
    out = {"success": True, "started": True, "startedAt": now, "local": False, "online": False}
    try:
        _sp.Popen([_sys.executable, str(here / "backup_json.py"), "--if-changed"], cwd=str(here), stdout=_sp.DEVNULL, stderr=_sp.DEVNULL, creationflags=flags)
        out["local"] = True
    except Exception as e:
        out["localError"] = str(e)[:150]
    if (here / "online_backup.py").is_file() and (here / "logs" / "online_backup.json").is_file():
        try:
            r = _sp.run(["schtasks", "/run", "/tn", "RIO online backup"], capture_output=True, timeout=20, creationflags=flags)    # the task runs as the logged-in user (who can see Google Drive)
            if r.returncode == 0:
                out["online"] = True
            else:
                _sp.Popen([_sys.executable, str(here / "online_backup.py"), "--no-local"], cwd=str(here), stdout=_sp.DEVNULL, stderr=_sp.DEVNULL, creationflags=flags)
                out["online"] = True
        except Exception as e:
            out["onlineError"] = str(e)[:150]
    return out

@app.get("/api/backup-now/status")
async def backup_now_status(since: float = 0):
    """what happened since the button was pressed: the time of the newest local backup, and the lines the online backup wrote to its log since then"""
    import json as _json, time as _time
    here = pathlib.Path(__file__).resolve().parent
    res = {"localTakenTs": 0, "online": []}
    try:
        st = _json.loads((here / "logs" / "backup_state.json").read_text(encoding="utf-8"))
        res["localTakenTs"] = float(st.get("takenTs") or 0)
        res["localCheckedTs"] = float(st.get("checkedTs") or 0)
        res["localUnchanged"] = bool(st.get("unchanged"))
        res["localFile"] = st.get("file") or ""
    except Exception:
        pass
    try:
        lf = here / "logs" / "online_backup.log"
        if lf.is_file():
            for ln in lf.read_text(encoding="utf-8", errors="replace").splitlines()[-60:]:
                m = re.match(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s+(.*)$", ln)
                if m and _time.mktime(_time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")) >= since - 2:
                    res["online"].append(m.group(2)[:200])
    except Exception:
        pass
    return res

@app.put("/api/quotations/{qid}")
async def update_quotation(qid: str, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    try:
        data = await request.json()
        data.pop("_id", None)
        items = data.get("Items", [])
        for item in items:
            item["TaxableValue"] = to_float(item.get("TaxableValue"))
            item["GSTRate"]      = to_float(item.get("GSTRate"))
            item["Total"]        = to_float(item.get("Total"))
        from bson import ObjectId
        col("quotations").update_one(
            {"_id": ObjectId(qid)},
            {"$set": data}
        )
        return {"success": True, "quotationNo": data.get("QuotationNo", "")}
    except Exception as e:
        return err(str(e), 500)


@app.middleware("http")
async def set_company_context(request, call_next):
    company = request.query_params.get("company", "rio")
    token = _company_ctx.set("rainbow" if company == "rainbow" else "rio")
    try:
        response = await call_next(request)
    finally:
        _company_ctx.reset(token)
    return response

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

def ok(data=None, **kwargs):
    if data is not None:
        return JSONResponse(content=data)
    return JSONResponse(content={"ok": True, **kwargs})

def err(msg, status=400):
    return JSONResponse(content={"error": msg}, status_code=status)

# ─────────────────────────────────────────────
#  LIVE HTML PATCHER — applied every request
# ─────────────────────────────────────────────
# ─────────────────────────────────────────────
#  SERVE HTML DASHBOARD
# ─────────────────────────────────────────────
# ── In-memory HTML cache ────────────────────────────────────────
# The main dashboard HTML is several MB. Re-reading it from disk on
# every single page load means every concurrent request holds its own
# full copy in memory at once — on Render's free 512MB tier, a handful
# of simultaneous loads can be enough to trigger an OOM kill (which
# shows up to users as every endpoint suddenly returning 502). Loading
# it once at startup and reusing the same string avoids that entirely,
# and is also faster since there's no disk I/O per request.
_HTML_CACHE = {}

def _load_html_cached(file_path):
    if file_path in _HTML_CACHE:
        return _HTML_CACHE[file_path]
    if not os.path.exists(file_path):
        return None
    with open(file_path, "r", encoding="utf-8") as f:
        content = f.read()
    _HTML_CACHE[file_path] = content
    logger.info(f"Cached {file_path} in memory ({len(content)} bytes)")
    return content


# The pages are always revalidated by the browser, so that an updated page is never replaced by an old copy from the cache.
_NO_CACHE = {"Cache-Control": "no-cache"}

# ── v366: installable app (PWA) so the taskbar / desktop icon is the RIO logo, not the Chrome icon ──
_PWA_DIR = os.path.dirname(os.path.abspath(__file__))

@app.get("/manifest.webmanifest")
async def pwa_manifest():
    m = {"id": "/", "name": "Rio ERP", "short_name": "Rio ERP", "description": "Rio Print Media ERP",
         "start_url": "/", "scope": "/", "display": "standalone", "background_color": "#1a237e", "theme_color": "#1a237e",
         "icons": [{"src": "/rio-pwa-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
                   {"src": "/rio-pwa-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"}]}
    return JSONResponse(m, media_type="application/manifest+json", headers=_NO_CACHE)

@app.get("/sw.js")
async def pwa_sw():
    js = "self.addEventListener('install',function(e){self.skipWaiting();});self.addEventListener('activate',function(e){e.waitUntil(self.clients.claim());});self.addEventListener('fetch',function(e){});"
    return Response(js, media_type="application/javascript", headers={"Cache-Control": "no-cache", "Service-Worker-Allowed": "/"})

_ICON192 = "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"
_ICON512 = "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"
_ICOFAV = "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"
import base64 as _b64
_ICON_BYTES = {192: _b64.b64decode(_ICON192), 512: _b64.b64decode(_ICON512)}
_ICO_BYTES = _b64.b64decode(_ICOFAV)

@app.get("/rio-pwa-{size}.png")
async def pwa_icon(size: int):
    return Response(_ICON_BYTES[192 if size == 192 else 512], media_type="image/png", headers={"Cache-Control": "no-cache"})

@app.get("/favicon.ico")
async def pwa_favicon():
    return Response(_ICO_BYTES, media_type="image/x-icon", headers={"Cache-Control": "no-cache"})

@app.get("/", response_class=HTMLResponse)
async def serve_dashboard(request: Request):
    html = _load_html_cached(HTML_FILE)
    if html is None:
        logger.error(f"HTML file not found: {HTML_FILE} — cwd={os.getcwd()}")
        return HTMLResponse(f"<h2>File not found: {HTML_FILE}</h2><p>CWD: {os.getcwd()}</p><p>Files: {os.listdir('.')[:20]}</p>", 404)
    return HTMLResponse(html, headers=_NO_CACHE)

@app.get("/mobile", response_class=HTMLResponse)
async def serve_mobile(request: Request):
    mobile_file = os.environ.get("MOBILE_FILE", "RIO_MOBILE.html")
    html = _load_html_cached(mobile_file)
    if html is None:
        return HTMLResponse(f"<h2>Mobile file not found: {mobile_file}</h2><p>CWD: {os.getcwd()}</p>", 404)
    return HTMLResponse(html, headers=_NO_CACHE)

@app.get("/stock", response_class=HTMLResponse)
async def serve_stock_mobile(request: Request):
    """Standalone, login-free Stock Ledger tool for production staff — same
    backend/DB as desktop and the main mobile app, just a single-purpose UI."""
    stock_file = os.environ.get("STOCK_MOBILE_FILE", "RIO_STOCK_MOBILE.html")
    html = _load_html_cached(stock_file)
    if html is None:
        return HTMLResponse(f"<h2>Stock mobile file not found: {stock_file}</h2><p>CWD: {os.getcwd()}</p>", 404)
    return HTMLResponse(html, headers=_NO_CACHE)

# ── CMY tools: real server-side protection, admin role only ────────────
# Unlike a password check baked into a standalone HTML file's own
# JavaScript (readable/bypassable by anyone who opens dev tools), this
# verifies the session token against the database on every request, the
# same way any other protected API call would. A token only exists after
# a real login through /api/auth/login, and is checked here server-side —
# not just hidden client-side — so there's no way to reach the tool
# without actually being logged in as admin, regardless of what a person
# does in their own browser.
def verify_admin_token(token: str):
    if not token:
        return None
    user = _db["rio_users"].find_one({"session_token": token}, {"_id": 0})
    if not user:
        return None
    if (user.get("role") or "").lower() != "admin":
        return None
    return user

def verify_user_token(token: str):
    """Same real server-side session check as verify_admin_token, but for
    any logged-in user, not just admins — Renu Contacts is a regular
    feature, not an admin-only tool."""
    if not token:
        return None
    user = _db["rio_users"].find_one({"session_token": token}, {"_id": 0})
    if not user:
        return None
    return user

# ── Server-side admin check for sensitive routes ─────────────────────────────────────────────
# The page already sends the login token as "Authorization: Bearer <token>". These helpers verify it
# against the database, so a sensitive action cannot be reached just by calling the URL directly -
# hiding a button in the page is not protection. EMERGENCY SWITCH: set the environment variable
# RIO_ENFORCE_ADMIN=0 on Render to turn the check off if it ever locks the owner out.
API_LEVEL = 3          # bump only when the page starts depending on new server behaviour (2 = invoice duplicate-number tools, 3 = remove-duplicate route + delete of the last printed invoice)
API_BUILD = "v366"

def _enforce_admin() -> bool:
    return os.getenv("RIO_ENFORCE_ADMIN", "1").strip() != "0"

def _bearer_token(request: Request) -> str:
    h = (request.headers.get("authorization") or "").strip()
    return h[7:].strip() if h.lower().startswith("bearer ") else ""

async def admin_guard(request: Request):
    """None if the caller may proceed, otherwise the error response to return."""
    if not _enforce_admin(): return None
    if not await ensure_db(): return err("Database not connected", 503)
    tok = _bearer_token(request)
    if not tok:
        return err("Login required - no session token was sent. Please log out and log in again.", 401)
    me = _db["rio_users"].find_one({"session_token": tok}, {"_id": 0})
    if not me:
        return err("Your session has expired (it also ends when the same user logs in somewhere else). Please log out and log in again.", 401)
    if (me.get("role") or "").lower() != "admin":
        return err("Admin access is required for this action.", 403)
    return None

def _access_denied_page(reason: str):
    return HTMLResponse(f"""<!DOCTYPE html><html><head><meta charset="UTF-8">
<title>Access Denied</title>
<style>body{{background:#16171a;color:#e8e6e1;font-family:'Nunito',sans-serif;
display:flex;align-items:center;justify-content:center;height:100vh;margin:0;text-align:center;}}
.box{{max-width:420px;padding:32px;}}
h1{{font-size:1.3rem;margin-bottom:12px;}}
p{{color:#8a8d94;font-size:0.9rem;line-height:1.6;}}</style></head>
<body><div class="box"><h1>🔒 Access Denied</h1><p>{reason}</p>
<p>Please open this tool from within the Rio ERP (logged in as an admin), not as a direct link.</p></div></body></html>""", status_code=403)

@app.get("/cmy-tool", response_class=HTMLResponse)
async def serve_cmy_tool(request: Request, token: str = ""):
    if not await ensure_db():
        return _access_denied_page("Database not connected — please try again in a moment.")
    if not verify_admin_token(token):
        return _access_denied_page("This tool is restricted to admin accounts, and your session could not be verified.")
    cmy_file = os.environ.get("CMY_TOOL_FILE", "CMY_Color_Correction.html")
    html = _load_html_cached(cmy_file)
    if html is None:
        return HTMLResponse(f"<h2>CMY tool file not found: {cmy_file}</h2><p>CWD: {os.getcwd()}</p>", 404)
    return HTMLResponse(html, headers=_NO_CACHE)

@app.get("/cmy-layer-proof", response_class=HTMLResponse)
async def serve_cmy_layer_proof(request: Request, token: str = ""):
    if not await ensure_db():
        return _access_denied_page("Database not connected — please try again in a moment.")
    if not verify_admin_token(token):
        return _access_denied_page("This tool is restricted to admin accounts, and your session could not be verified.")
    layer_file = os.environ.get("CMY_LAYER_TOOL_FILE", "CMY_Layer_Proof_PSD.html")
    html = _load_html_cached(layer_file)
    if html is None:
        return HTMLResponse(f"<h2>CMY Layer Proof file not found: {layer_file}</h2><p>CWD: {os.getcwd()}</p>", 404)
    return HTMLResponse(html, headers=_NO_CACHE)

@app.get("/renu-contacts", response_class=HTMLResponse)
async def serve_renu_contacts(request: Request):
    """Standalone Renu Contacts page — separate URL, separate HTML file,
    own DB collection. No login required by design: opening this URL
    directly (e.g. rio-print-media.onrender.com/renu-contacts) shows the
    page immediately, on both desktop and mobile."""
    if not await ensure_db():
        return _access_denied_page("Database not connected — please try again in a moment.")
    renu_file = os.environ.get("RENU_CONTACTS_FILE", "Renu_Contacts.html")
    html = _load_html_cached(renu_file)
    if html is None:
        return HTMLResponse(f"<h2>Renu Contacts file not found: {renu_file}</h2><p>CWD: {os.getcwd()}</p>", 404)
    return HTMLResponse(html, headers=_NO_CACHE)

@app.get("/debt-and-loan", response_class=HTMLResponse)
async def serve_debt_and_loan(request: Request):
    """Standalone Debt & Loan tracker — separate URL, separate HTML file,
    own DB collections, and its OWN independent login (not the main
    rio_users accounts). The page itself loads freely so its login form
    can display; the actual protection is enforced API-side, on every
    /api/debt-members and /api/debt-transactions call, via a token this
    page's own login endpoint issues."""
    if not await ensure_db():
        return _access_denied_page("Database not connected — please try again in a moment.")
    dl_file = os.environ.get("DEBT_LOAN_FILE", "Debt_and_Loan.html")
    html = _load_html_cached(dl_file)
    if html is None:
        return HTMLResponse(f"<h2>Debt and Loan file not found: {dl_file}</h2><p>CWD: {os.getcwd()}</p>", 404)
    return HTMLResponse(html, headers=_NO_CACHE)

@app.get("/pay", response_class=HTMLResponse)
async def redirect_to_upi(pa: str = "", pn: str = "", am: str = "", tn: str = "", cu: str = "INR"):
    """Shows explicit GPay / PhonePe / Paytm / Other-UPI-app buttons rather
    than auto-redirecting straight to the generic upi:// scheme. Auto-
    redirecting hands the choice to the phone's OS-level "default app for
    this link type" setting - which is very often the bank's own app
    (many bank apps register as UPI handlers too), not a real chooser.
    Giving separate buttons, each using that app's own deep-link scheme,
    means the customer picks the app themselves instead of the OS
    deciding silently on their behalf."""
    import html as html_module
    # This route is publicly reachable, so every query param must be
    # HTML-escaped before being embedded in the response - otherwise
    # anyone could craft a /pay?pn=<script>... URL and have it execute.
    safe_pa, safe_pn, safe_am, safe_tn, safe_cu = (html_module.escape(v) for v in (pa, pn, am, tn, cu))

    def build_params(extra=""):
        params = [f"pa={safe_pa}", f"pn={safe_pn}", f"cu={safe_cu}"]
        if safe_am:
            params.append(f"am={safe_am}")
        if safe_tn:
            params.append(f"tn={safe_tn}")
        return "&".join(params) + extra

    upi_generic = "upi://pay?" + build_params()
    gpay_link = "tez://upi/pay?" + build_params()
    phonepe_link = "phonepe://pay?" + build_params()
    paytm_link = "paytmmp://pay?" + build_params()

    amount_line = f"Amount: ₹{safe_am}" if safe_am else "You'll be asked to enter the amount"
    # QR image rendered via a free QR-generation image API (no JS library
    # needed) - encodes the same generic UPI link, so scanning it with
    # any UPI app's own QR scanner works exactly like tapping the link.
    from urllib.parse import quote as _urlquote
    qr_img_url = "https://api.qrserver.com/v1/create-qr-code/?size=220x220&data=" + _urlquote(upi_generic)
    html_out = f"""<!DOCTYPE html>
<html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Pay {safe_pn}</title>
<style>
  body {{ font-family: -apple-system, sans-serif; text-align:center; padding:40px 20px; background:#f0f2f8; margin:0; }}
  .card {{ background:white; border-radius:14px; padding:28px 20px; max-width:360px; margin:0 auto; box-shadow:0 4px 20px rgba(0,0,0,0.08); }}
  h2 {{ margin:0 0 4px; font-size:1.1rem; color:#1a1a2e; }}
  p.sub {{ color:#888; font-size:0.85rem; margin:0 0 24px; }}
  a.app-btn, button.app-btn {{ display:flex; align-items:center; justify-content:center; gap:10px; height:48px; border-radius:10px; margin-bottom:12px; text-decoration:none; font-weight:700; font-size:0.9rem; border:none; width:100%; cursor:pointer; font-family:inherit; }}
  .gpay {{ background:#fff; border:1.5px solid #ddd; color:#1a1a2e; }}
  .phonepe {{ background:#5f259f; color:white; }}
  .paytm {{ background:#00baf2; color:white; }}
  .other {{ background:#f5f5f5; color:#555; border:1.5px solid #ddd; }}
  .qrbtn {{ background:white; color:#2e7d32; border:1.5px solid #2e7d32; }}
  .bankbtn {{ background:white; color:#1565c0; border:1.5px solid #1565c0; }}
  .bankgo {{ background:#1565c0; color:white; margin-top:8px; height:40px; }}
  #qr-box {{ display:none; margin-top:6px; }}
  #qr-box img {{ border-radius:10px; border:1.5px solid #eee; }}
  #bank-box {{ display:none; margin-top:6px; text-align:left; }}
  #bank-select {{ width:100%; height:44px; border:1.5px solid #ddd; border-radius:8px; padding:0 12px; font-size:0.85rem; font-family:inherit; margin-bottom:8px; }}
</style>
</head>
<body>
<div class="card">
<h2>Pay {safe_pn}</h2>
<p class="sub">{amount_line}</p>
<a class="app-btn gpay" href="{gpay_link}">Pay with GPay</a>
<a class="app-btn phonepe" href="{phonepe_link}">Pay with PhonePe</a>
<a class="app-btn paytm" href="{paytm_link}">Pay with Paytm</a>
<a class="app-btn other" href="{upi_generic}">Other UPI App</a>
<button class="app-btn qrbtn" onclick="document.getElementById('qr-box').style.display = document.getElementById('qr-box').style.display === 'none' ? 'block' : 'none';">Show &amp; Scan QR</button>
<div id="qr-box"><img src="{qr_img_url}" width="220" height="220" alt="UPI QR code"><p style="font-size:0.7rem;color:#888;margin-top:8px;">Scan this with any UPI app's camera/QR scanner</p></div>

<button class="app-btn bankbtn" onclick="document.getElementById('bank-box').style.display = document.getElementById('bank-box').style.display === 'none' ? 'block' : 'none';">Open Mobile Banking</button>
<div id="bank-box">
  <select id="bank-select">
    <option value="">Select your bank…</option>
    <option value="sbiyono://">SBI (YONO)</option>
    <option value="hdfcbank://">HDFC Bank</option>
    <option value="icicibank://">ICICI Bank (iMobile)</option>
    <option value="axismobile://">Axis Bank</option>
    <option value="kotak811://">Kotak Mahindra Bank</option>
    <option value="pnbone://">Punjab National Bank</option>
    <option value="indianbank://">Indian Bank</option>
  </select>
  <button class="app-btn bankgo" onclick="openBankApp()">Go</button>
  <p id="bank-error" style="font-size:0.72rem;color:#c62828;margin-top:8px;display:none;"></p>
  <p style="font-size:0.65rem;color:#aaa;margin-top:8px;">Note: this opens your bank's own app to make a transfer manually — it won't carry over the amount or payee automatically like the UPI options above.</p>
</div>

<p style="font-size:0.7rem;color:#aaa;margin-top:16px;">If a button doesn't open its app, that app may not be installed - try another option above.</p>
</div>
<script>
function openBankApp() {{
  const scheme = document.getElementById('bank-select').value;
  const errEl = document.getElementById('bank-error');
  errEl.style.display = 'none';
  if (!scheme) {{ errEl.textContent = 'Select a bank first'; errEl.style.display = 'block'; return; }}
  // There's no reliable way for a web page to confirm whether a specific
  // app is actually installed - browsers intentionally don't expose that
  // (it would be a fingerprinting/privacy risk). This timeout-based
  // approach is the common workaround: attempt the app link, and if the
  // page is still visible after ~1.5s (meaning nothing intercepted it
  // and took over), assume the app isn't installed and show a message.
  // It's an approximation, not a guarantee.
  let appOpened = false;
  window.addEventListener('blur', function onBlur() {{ appOpened = true; window.removeEventListener('blur', onBlur); }});
  window.location.href = scheme;
  setTimeout(() => {{
    if (!appOpened) {{
      errEl.textContent = "This bank's app doesn't seem to be installed, or doesn't support this link.";
      errEl.style.display = 'block';
    }}
  }}, 1500);
}}
</script>
</body></html>"""
    return HTMLResponse(html_out)

@app.get("/ledger", response_class=HTMLResponse)
async def serve_ledger(request: Request):
    """Standalone ledger diagnostic page"""
    LEDGER_FILE = "RIO_PRINT_MEDIA_ERP_ledger.html"
    if not os.path.exists(LEDGER_FILE):
        return HTMLResponse(f"<h2>Ledger file not found: {LEDGER_FILE}</h2>", 404)
    with open(LEDGER_FILE, "r", encoding="utf-8") as f:
        html = f.read()
    return HTMLResponse(html, headers=_NO_CACHE)

# ─────────────────────────────────────────────
#  MOBILE APP
# ─────────────────────────────────────────────


@app.post("/api/log")
async def client_log(request: Request):
    try:
        body = await request.json()
    except Exception:
        return JSONResponse(content={"ok": False}, status_code=400)
    level   = str(body.get("level",  "INFO")).upper()
    user    = str(body.get("user",   "unknown"))
    action  = str(body.get("action", ""))
    detail  = str(body.get("detail", ""))
    msg = f"[CLIENT] user={user} | {action} | {detail}"
    if level == "ERROR":
        logger.error(msg)
    elif level == "WARN":
        logger.warning(msg)
    else:
        logger.info(msg)
    return {"ok": True}


@app.get("/api/ping")
async def ping():
    connected = await ensure_db()
    if not connected:
        return JSONResponse(
            content={"ok": False, "error": "MongoDB not connected. Check MONGO_URI on Render.", "db": MONGO_DB},
            status_code=503
        )
    # ensure_db() already verified the connection with a fresh ping internally
    # (in a worker thread) — no need to block the event loop again here.
    return {"ok": True, "db": MONGO_DB, "server": "MongoDB Atlas", "connected": True}

@app.get("/api/companies")
def list_companies():
    return JSONResponse({"companies":[{"id":"rio","name":"RIO PRINT MEDIA"},{"id":"rainbow","name":"RAINBOW UMBRELLAS"}]})

@app.post("/api/sync-rainbow")
def sync_rainbow():
    if not _client: return JSONResponse({"ok":False,"error":"DB not connected"},status_code=503)
    rio_db=_client[MONGO_DB]; rb_db=_client[MONGO_DB_RAINBOW]
    results={}
    for c in ["clients","rio_clients","products","categories","sizes"]:
        try:
            docs=list(rio_db[c].find({},{"_id":0}))
            if docs: rb_db[c].delete_many({}); rb_db[c].insert_many(docs); results[c]=len(docs)
            else: results[c]=0
        except Exception as e: results[c]=f"err:{e}"
    return JSONResponse({"ok":True,"synced":results})

@app.get("/api/debug")
async def debug_info():
    """Public debug endpoint — shows connection state without exposing credentials"""
    safe_uri = re.sub(r':(.*?)@', ':***@', MONGO_URI) if MONGO_URI else "NOT SET"
    return JSONResponse(content={
        "mongo_uri_set": bool(MONGO_URI),
        "mongo_uri_masked": safe_uri[:80] if MONGO_URI else "NOT SET",
        "mongo_db": MONGO_DB,
        "db_connected": _db_connected,
        "hint": "If db_connected=false, go to MongoDB Atlas → Network Access → Add 0.0.0.0/0"
    })

# ─────────────────────────────────────────────
#  SALES RECORDS
# ─────────────────────────────────────────────
@app.get("/api/sales")
async def get_sales(
    limit: int = Query(2000, ge=1, le=5000),
    skip: int = Query(0, ge=0),
    fy: Optional[str] = Query(None),
    fr: Optional[str] = Query(None, alias="from"),
    to: Optional[str] = Query(None),
    scope: Optional[str] = Query(None),
    user: Optional[str] = Query(None)
):
    if not await ensure_db():
        return JSONResponse(content=[], status_code=503)
    try:
        query = {}
        if fy:
            fy_from, fy_to = fy_range(fy)
            if fy_from and fy_to:
                query = {"$or": [
                    {"FY": fy},
                    {"$and": [{"FY": {"$in": [None, ""]}}, {"OrderDate": {"$gte": fy_from, "$lte": fy_to}}]}
                ]}
        if fr or to:
            # OrderDate stored as YYYY-MM-DD — filter by range
            date_q = {}
            if fr: date_q["$gte"] = fr
            if to: date_q["$lte"] = to
            if query:
                query = {"$and": [query, {"OrderDate": date_q}]}
            else:
                query["OrderDate"] = date_q
        if scope == "own" and user:
            query["createdBy"] = user
        rows = list(col("sales_records").find(query, {"_id": 0})
                    .sort("SNo", DESCENDING).skip(skip).limit(limit))
        return JSONResponse(content=rows)
    except Exception as e:
        logger.error(f"get_sales error: {e}")
        return JSONResponse(content=[], status_code=500)

def _sanitize_sale_items(items):
    """Validates/cleans the Rio dynamic multi-product Items array before storage.
    Unlimited products (Add Product button) — each item is a distinct product row
    with its own size/qty/rate/GST rate, unlike the old fixed Size1/2/3 fields."""
    if not isinstance(items, list):
        return []
    out = []
    for it in items:
        if not isinstance(it, dict):
            continue
        qty = to_float(it.get("Qty"), 0.0)
        rate = to_float(it.get("Rate"), 0.0)
        if not (it.get("ProductId") or qty or rate):
            continue
        out.append({
            "ProductId":   it.get("ProductId", ""),
            "ProductName": it.get("ProductName", ""),
            "HSN":         it.get("HSN", ""),
            "Size":        it.get("Size", ""),
            "Qty":         qty,
            "Rate":        rate,
            "Amt":         to_float(it.get("Amt"), 0.0),
            "GSTRate":     to_float(it.get("GSTRate"), 0.0),
        })
    return out

_DUP_FIELDS = ("BillToAddress", "ShipToAddress", "State", "StateCode", "Mobile", "GSTNo", "Email", "CustomerType")

def _name_regex(name):
    """matches the same name ignoring capital letters and extra spaces (Ashish Pandey = ASHISH  PANDEY)"""
    parts = [re.escape(p) for p in str(name or "").split()]
    return re.compile("^\\s*" + "\\s+".join(parts) + "\\s*$", re.IGNORECASE) if parts else None

def _canonical_client(name, created_by=""):
    """returns the customer name as it is already saved (same name ignoring capitals / spaces); adds the customer only when there is none"""
    name = " ".join(str(name or "").split())
    if not name:
        return ""
    ex = shared_col("rio_clients").find_one({"ClientName": _name_regex(name)}, {"_id": 0, "ClientName": 1})
    if ex and (ex.get("ClientName") or "").strip():
        return ex["ClientName"].strip()
    shared_col("rio_clients").insert_one({"Id": next_id("rio_clients"), "ClientName": name, "createdBy": created_by})
    return name

def auto_merge_empty_duplicate_customers():
    """Safe clean-up, run at every start: customers with the same name apart from capitals / extra spaces are merged ONLY
    when exactly one of them has details (mobile, GST, address ...) and the others are empty shells (just the name).
    Sales, invoices and quotations of the empty ones are moved to the full record. Anything less clear is left to the Find-duplicates tool."""
    coll = shared_col("rio_clients")
    groups = {}
    for c in coll.find({}, {"_id": 0}):
        key = " ".join(str(c.get("ClientName") or c.get("Name") or "").split()).lower()
        if key:
            groups.setdefault(key, []).append(c)
    merged = 0
    for recs in groups.values():
        if len(recs) < 2:
            continue
        full = [r for r in recs if any(str(r.get(k) or "").strip() for k in _DUP_FIELDS)]
        empty = [r for r in recs if not any(str(r.get(k) or "").strip() for k in _DUP_FIELDS)]
        if len(full) != 1 or not empty:
            continue
        keep = full[0]
        keep_name = (keep.get("ClientName") or keep.get("Name") or "").strip()
        for r in empty:
            rx = _name_regex(r.get("ClientName") or r.get("Name") or "")
            try:
                if rx:
                    col("sales_records").update_many({"Customer": rx}, {"$set": {"Customer": keep_name}})
                for cn in ("sales_invoices", "quotations"):
                    if r.get("Id") is not None:
                        col(cn).update_many({"CustomerId": r.get("Id")}, {"$set": {"CustomerName": keep_name, "CustomerId": keep.get("Id")}})
                    if rx:
                        col(cn).update_many({"CustomerName": rx}, {"$set": {"CustomerName": keep_name}})
            except Exception as e:
                logger.warning(f"duplicate customer clean-up: {e}")
            coll.delete_one({"Id": r.get("Id")})
            merged += 1
    return merged

@app.post("/api/sales")
async def post_sales(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    sno = next_id("sales_records", "SNo")
    doc = {
        "SNo": sno,
        "createdBy":          b.get("createdBy", ""),
        "Customer":           b.get("Customer", ""),
        "Category":           b.get("Category", ""),
        "ProductSize":        b.get("ProductSize", ""),
        "Size1":              b.get("Size1", ""),
        "Qty1":               b.get("Qty1", ""),
        "Size2":              b.get("Size2", ""),
        "Qty2":               b.get("Qty2", ""),
        "Size3":              b.get("Size3", ""),
        "Qty3":               b.get("Qty3", ""),
        "Items":              _sanitize_sale_items(b.get("Items")),
        "BillingType":        b.get("BillingType", ""),
        "JobName":            b.get("JobName", ""),
        "OrderDate":          b.get("OrderDate"),
        "TotalAmount":        to_float(b.get("TotalAmount")),
        "AdvanceAmt":         to_float(b.get("AdvanceAmt")),
        "AdvanceDate":        b.get("AdvanceDate"),
        "AdvanceMode":        b.get("AdvanceMode", ""),
        "AdvanceActualMode":        str(b.get("AdvanceActualMode", "") or "").strip(),
        "AdvanceDetails":     b.get("AdvanceDetails", ""),
        "BalanceSettledAmt":  to_float(b.get("BalanceSettledAmt")),
        "BalanceDate":        b.get("BalanceDate"),
        "BalanceMode":        b.get("BalanceMode", ""),
        "BalanceActualMode":        str(b.get("BalanceActualMode", "") or "").strip(),
        "Balance1Details":    b.get("Balance1Details", ""),
        "Balance2Amt":        to_float(b.get("Balance2Amt")),
        "Balance2Date":       b.get("Balance2Date"),
        "Balance2Mode":       b.get("Balance2Mode", ""),
        "Balance2ActualMode":       str(b.get("Balance2ActualMode", "") or "").strip(),
        "Balance2Details":    b.get("Balance2Details", ""),
        "Balance3Amt":        to_float(b.get("Balance3Amt")),
        "Balance3Date":       b.get("Balance3Date"),
        "Balance3Mode":       b.get("Balance3Mode", ""),
        "Balance3ActualMode":       str(b.get("Balance3ActualMode", "") or "").strip(),
        "Balance3Details":    b.get("Balance3Details", ""),
        "Balance4Amt":        to_float(b.get("Balance4Amt")),
        "Balance4Date":       b.get("Balance4Date"),
        "Balance4Mode":       b.get("Balance4Mode", ""),
        "Balance4ActualMode":       str(b.get("Balance4ActualMode", "") or "").strip(),
        "Balance4Details":    b.get("Balance4Details", ""),
        "RemainingBalance":   to_float(b.get("RemainingBalance")),
        "CustomerGST":        b.get("CustomerGST", ""),
        "CustomerStateCode":  b.get("CustomerStateCode", ""),
        "ProductId":          to_int(b.get("ProductId")),
        "ProductId2":         to_int(b.get("ProductId2")),
        "Rate1":              to_float(b.get("Rate1")),
        "Rate2":              to_float(b.get("Rate2")),
        "Rate3":              to_float(b.get("Rate3")),
        "Amt1":               to_float(b.get("Amt1"), 0.0),
        "Amt2":               to_float(b.get("Amt2"), 0.0),
        "Amt3":               to_float(b.get("Amt3"), 0.0),
        "GSTRate1":           to_float(b.get("GSTRate1"), 0.0),
        "GSTRate2":           to_float(b.get("GSTRate2"), 0.0),
        "GSTRate3":           to_float(b.get("GSTRate3"), 0.0),
        "InvoiceNo":          b.get("InvoiceNo", ""),
        "PFDesc":             b.get("PFDesc", ""),
        "PFAmt":              to_float(b.get("PFAmt"), 0.0),
        "PFGst":              to_float(b.get("PFGst"), 0.0),
        "PFTotal":            to_float(b.get("PFTotal"), 0.0),
        "EyeletQty":          to_float(b.get("EyeletQty"), 0.0),
        "EyeletRate":         to_float(b.get("EyeletRate"), 0.0),
        "EyeletTotal":        to_float(b.get("EyeletTotal"), 0.0),
        "FY":                 fy_from_date(b.get("OrderDate") or datetime.now().strftime("%Y-%m-%d")),
        "UpdatedAt":          datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    col("sales_records").insert_one(doc)
    # Auto-add client: the same name in other capitals / spacing is the SAME customer (no duplicate any more)
    if doc["Customer"]:
        canon = _canonical_client(doc["Customer"], doc.get("createdBy", ""))
        if canon and canon != doc["Customer"]:
            doc["Customer"] = canon
            col("sales_records").update_one({"SNo": sno}, {"$set": {"Customer": canon}})
    # Ledger credits
    payments = [
        {"Amt": doc["AdvanceAmt"],        "Date": doc["AdvanceDate"],  "Mode": doc["AdvanceMode"]},
        {"Amt": doc["BalanceSettledAmt"], "Date": doc["BalanceDate"],  "Mode": doc["BalanceMode"]},
        {"Amt": doc["Balance2Amt"],       "Date": doc["Balance2Date"], "Mode": doc["Balance2Mode"]},
        {"Amt": doc["Balance3Amt"],       "Date": doc["Balance3Date"], "Mode": doc["Balance3Mode"]},
        {"Amt": doc["Balance4Amt"],       "Date": doc["Balance4Date"], "Mode": doc["Balance4Mode"]},
    ]
    set_sales_ledger_credits(sno, doc["Customer"], doc["JobName"], payments)
    return ok({"ok": True, "SNo": sno})

@app.put("/api/sales/{sno}")
async def put_sales(sno: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    update = {
        "Customer":           b.get("Customer", ""),
        "Category":           b.get("Category", ""),
        "ProductSize":        b.get("ProductSize", ""),
        "Size1":              b.get("Size1", ""),
        "Qty1":               b.get("Qty1", ""),
        "Size2":              b.get("Size2", ""),
        "Qty2":               b.get("Qty2", ""),
        "Size3":              b.get("Size3", ""),
        "Qty3":               b.get("Qty3", ""),
        "Items":              _sanitize_sale_items(b.get("Items")),
        "BillingType":        b.get("BillingType", ""),
        "JobName":            b.get("JobName", ""),
        "OrderDate":          b.get("OrderDate"),
        "TotalAmount":        to_float(b.get("TotalAmount")),
        "AdvanceAmt":         to_float(b.get("AdvanceAmt")),
        "AdvanceDate":        b.get("AdvanceDate"),
        "AdvanceMode":        b.get("AdvanceMode", ""),
        "AdvanceActualMode":        str(b.get("AdvanceActualMode", "") or "").strip(),
        "AdvanceDetails":     b.get("AdvanceDetails", ""),
        "BalanceSettledAmt":  to_float(b.get("BalanceSettledAmt")),
        "BalanceDate":        b.get("BalanceDate"),
        "BalanceMode":        b.get("BalanceMode", ""),
        "BalanceActualMode":        str(b.get("BalanceActualMode", "") or "").strip(),
        "Balance1Details":    b.get("Balance1Details", ""),
        "Balance2Amt":        to_float(b.get("Balance2Amt")),
        "Balance2Date":       b.get("Balance2Date"),
        "Balance2Mode":       b.get("Balance2Mode", ""),
        "Balance2ActualMode":       str(b.get("Balance2ActualMode", "") or "").strip(),
        "Balance2Details":    b.get("Balance2Details", ""),
        "Balance3Amt":        to_float(b.get("Balance3Amt")),
        "Balance3Date":       b.get("Balance3Date"),
        "Balance3Mode":       b.get("Balance3Mode", ""),
        "Balance3ActualMode":       str(b.get("Balance3ActualMode", "") or "").strip(),
        "Balance3Details":    b.get("Balance3Details", ""),
        "Balance4Amt":        to_float(b.get("Balance4Amt")),
        "Balance4Date":       b.get("Balance4Date"),
        "Balance4Mode":       b.get("Balance4Mode", ""),
        "Balance4ActualMode":       str(b.get("Balance4ActualMode", "") or "").strip(),
        "Balance4Details":    b.get("Balance4Details", ""),
        "RemainingBalance":   to_float(b.get("RemainingBalance")),
        "CustomerGST":        b.get("CustomerGST", ""),
        "CustomerStateCode":  b.get("CustomerStateCode", ""),
        "ProductId":          to_int(b.get("ProductId")),
        "ProductId2":         to_int(b.get("ProductId2")),
        "Rate1":              to_float(b.get("Rate1")),
        "Rate2":              to_float(b.get("Rate2")),
        "Rate3":              to_float(b.get("Rate3")),
        "Amt1":               to_float(b.get("Amt1"), 0.0),
        "Amt2":               to_float(b.get("Amt2"), 0.0),
        "Amt3":               to_float(b.get("Amt3"), 0.0),
        "GSTRate1":           to_float(b.get("GSTRate1"), 0.0),
        "GSTRate2":           to_float(b.get("GSTRate2"), 0.0),
        "GSTRate3":           to_float(b.get("GSTRate3"), 0.0),
        "PFDesc":             b.get("PFDesc", ""),
        "PFAmt":              to_float(b.get("PFAmt"), 0.0),
        "PFGst":              to_float(b.get("PFGst"), 0.0),
        "PFTotal":            to_float(b.get("PFTotal"), 0.0),
        "EyeletQty":          to_float(b.get("EyeletQty"), 0.0),
        "EyeletRate":         to_float(b.get("EyeletRate"), 0.0),
        "EyeletTotal":        to_float(b.get("EyeletTotal"), 0.0),
        "FY":                 fy_from_date(b.get("OrderDate") or datetime.now().strftime("%Y-%m-%d")),
        "UpdatedAt":          datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    if update.get("Customer"):
        update["Customer"] = _canonical_client(update["Customer"], "")
    col("sales_records").update_one({"SNo": sno}, {"$set": update})
    payments = [
        {"Amt": update["AdvanceAmt"],        "Date": update["AdvanceDate"],  "Mode": update["AdvanceMode"]},
        {"Amt": update["BalanceSettledAmt"], "Date": update["BalanceDate"],  "Mode": update["BalanceMode"]},
        {"Amt": update["Balance2Amt"],       "Date": update["Balance2Date"], "Mode": update["Balance2Mode"]},
        {"Amt": update["Balance3Amt"],       "Date": update["Balance3Date"], "Mode": update["Balance3Mode"]},
        {"Amt": update["Balance4Amt"],       "Date": update["Balance4Date"], "Mode": update["Balance4Mode"]},
    ]
    set_sales_ledger_credits(sno, update["Customer"], update["JobName"], payments)
    return ok()

@app.delete("/api/sales/{sno}")
async def delete_sales(sno: int):
    if not await ensure_db(): return err("Database not connected", 503)
    # Find affected accounts before deleting so we can recalc their balances
    affected_entries = list(col("account_ledger").find(
        {"SalesRef": sno}, {"AccountName": 1, "FY": 1}
    ))
    affected = set((e["AccountName"], e["FY"]) for e in affected_entries if e.get("AccountName") and e.get("FY"))
    col("account_ledger").delete_many({"SalesRef": sno})
    col("sales_records").delete_one({"SNo": sno})
    # Recalculate running balances for all affected accounts
    for acct, fy in affected:
        recalc_ledger_balances(acct, fy)
    return ok()

@app.post("/api/sales/{sno}/invoiceno")
async def patch_sales_invoiceno(sno: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    new_no = b.get("InvoiceNo", "") or ""
    cur = col("sales_records").find_one({"SNo": sno}, {"_id": 0, "InvoiceNo": 1}) or {}
    upd = {"InvoiceNo": new_no}
    if not new_no or (cur.get("InvoiceNo") or "") != new_no:
        upd["InvoiceId"] = 0                                    # a different number is a different invoice: the exact link no longer applies
    col("sales_records").update_one({"SNo": sno}, {"$set": upd})
    return ok()


@app.get("/api/sales/{sno}/invoice-status")
async def sales_invoice_status(sno: int):
    """Does this sales entry already have its invoice? (exact, by invoice Id when the link has one)"""
    if not await ensure_db(): return err("Database not connected", 503)
    sale = col("sales_records").find_one({"SNo": sno}, {"_id": 0, "SNo": 1, "InvoiceNo": 1, "InvoiceId": 1, "OrderDate": 1})
    if not sale: return err("Sales entry not found", 404)
    inv = _linked_invoice(sale)
    out = {"linked": bool((sale.get("InvoiceNo") or "").strip() or to_int(sale.get("InvoiceId"), 0)), "invoiceNo": (sale.get("InvoiceNo") or "").strip(),
           "exists": bool(inv and inv.get("Status") != "Cancelled")}
    if inv:
        out.update({"invoiceId": inv.get("Id"), "invoiceNo": inv.get("InvoiceNo") or out["invoiceNo"], "invoiceDate": inv.get("InvoiceDate"), "fy": _inv_fy(inv), "status": inv.get("Status") or ""})
    return ok(out)

# ─────────────────────────────────────────────
#  EXPENSES
# ─────────────────────────────────────────────
@app.get("/api/expenses")
async def get_expenses(scope: Optional[str] = Query(None), user: Optional[str] = Query(None)):
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    query = {}
    if scope == "own" and user:
        query["createdBy"] = user
    rows = list(col("daily_expenses").find(query, {"_id": 0}).sort([("ExpDate", DESCENDING), ("Id", DESCENDING)]))
    return JSONResponse(content=rows)

@app.post("/api/expenses")
async def post_expenses(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    amt = to_float(b.get("Amount"), 0.0)
    # duplicate check (new entries only): same date + same category + sub-category already entered?
    if not b.get("Force"):
        try:
            same = list(col("daily_expenses").find({"ExpDate": b.get("ExpDate"), "Category": b.get("Category", ""), "SubCategory": b.get("SubCategory", "")}, {"_id": 0}))
        except Exception:
            same = []
        if same:
            exact = [r for r in same if abs(to_float(r.get("Amount"), 0.0) - amt) < 0.005]
            kind = "same" if exact else "different"
            shown = exact if exact else same
            ex = [{"Id": r.get("Id"), "Amount": to_float(r.get("Amount"), 0.0), "PaymentMode": r.get("PaymentMode", ""), "Description": r.get("Description", "")} for r in shown]
            what = "%s / %s on %s" % (b.get("Category", ""), b.get("SubCategory", ""), b.get("ExpDate", ""))
            if kind == "same":
                msg = "The same entry is already present: %s, amount Rs.%s." % (what, ("%.2f" % amt))
            else:
                msg = "An entry for %s is already present with a different amount: %s (you are entering Rs.%s)." % (what, ", ".join("Rs.%.2f" % e["Amount"] for e in ex), "%.2f" % amt)
            return JSONResponse(content={"ok": False, "duplicate": kind, "existing": ex, "entered": amt, "error": msg}, status_code=200)
    new_id = next_id("daily_expenses")
    doc = {
        "Id":          new_id,
        "createdBy":   (b.get("createdBy") or "").strip(),
        "ExpDate":     b.get("ExpDate"),
        "Category":    b.get("Category", ""),
        "SubCategory": b.get("SubCategory", ""),
        "PaymentMode": b.get("PaymentMode", ""),
        "Description": b.get("Description", ""),
        "Amount":      amt,
    }
    col("daily_expenses").insert_one(doc)
    # Auto-create ledger debit
    pm = (b.get("PaymentMode") or "").strip()
    acct_map = {"KVB MOM":"KVB MOM","KVB Mani":"KVB Mani","Indian Bank":"Indian Bank","Cash":"Cash Balance"}
    acct = acct_map.get(pm)
    if acct and new_id:
        exp_date = (b.get("ExpDate") or "").strip()
        fy = fy_from_date(exp_date)
        if fy:
            sub_cat = (b.get("SubCategory") or "").strip()
            desc_str = (b.get("Description") or "").strip()
            desc = f"Expense: {sub_cat} — {desc_str}" if desc_str else f"Expense: {sub_cat}"
            last = col("account_ledger").find_one(
                {"AccountName": acct, "FY": fy},
                sort=[("EntryDate", DESCENDING), ("Id", DESCENDING)]
            )
            prev_bal = to_float(last["Balance"]) if last else 0.0
            new_bal  = prev_bal - amt
            led_id   = next_id("account_ledger")
            col("account_ledger").insert_one({
                "Id": led_id, "AccountName": acct, "EntryDate": exp_date,
                "Description": desc, "CreditAmt": 0, "DebitAmt": amt,
                "Balance": new_bal, "EntryType": "Expense", "FY": fy,
                "ExpenseRef": new_id, "SalesRef": None
            })
    return ok({"ok": True, "id": new_id})


@app.put("/api/expense/{exp_id}")
@app.put("/api/billing/expense/{exp_id}")
async def put_expense(exp_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    amt = to_float(b.get("Amount"), 0.0)
    result = col("daily_expenses").update_one(
        {"Id": exp_id},
        {"$set": {
            "ExpDate":     b.get("ExpDate", ""),
            "Category":    b.get("Category", ""),
            "SubCategory": b.get("SubCategory", ""),
            "PaymentMode": b.get("PaymentMode", ""),
            "Description": b.get("Description", ""),
            "Amount":      amt,
        }}
    )
    if result.matched_count == 0:
        return err("Expense not found", 404)
    return ok({"success": True})

def _exp_mark_field(user):
    """the name of the field that holds THIS user's 'continue from here' mark (one mark per user; user names are made safe for a field name)"""
    return "ContinueMark_" + (re.sub(r"[^A-Za-z0-9_]", "_", (user or "").strip())[:40] or "default")


@app.post("/api/expenses/{exp_id}/mark")
async def mark_expense(exp_id: int, request: Request):
    """'Continue from here': marks ONE expense per user as the last one entered (the mark moves when another is marked), or removes the mark (mark=false).
    It is a plain field on the expense row: the ledger entry of the expense is not touched, and editing the expense keeps the mark."""
    if not await ensure_db(): return err("Database not connected", 503)
    try:
        b = await request.json()
    except Exception:
        b = {}
    b = b if isinstance(b, dict) else {}
    field = _exp_mark_field(b.get("user"))
    on = bool(b.get("mark", True))
    if not col("daily_expenses").find_one({"Id": exp_id}, {"_id": 0, "Id": 1}):
        return err("Expense not found", 404)
    at = datetime.utcnow().isoformat(timespec="seconds") + "Z"
    col("daily_expenses").update_many({field: {"$exists": True}}, {"$unset": {field: ""}})          # one mark per user
    if on:
        col("daily_expenses").update_one({"Id": exp_id}, {"$set": {field: at}})
    return ok({"success": True, "marked": exp_id if on else None, "at": at if on else None})


@app.delete("/api/expenses/{exp_id}")
async def delete_expense(exp_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("account_ledger").delete_many({"ExpenseRef": exp_id})
    col("daily_expenses").delete_one({"Id": exp_id})
    return ok()

# ─────────────────────────────────────────────
#  NOTES
# ─────────────────────────────────────────────
@app.get("/api/notes")
async def get_notes(fr: Optional[str] = Query(None, alias="from"), to: Optional[str] = Query(None)):
    query = {}
    if fr: query["NoteDate"] = {"$gte": fr}
    if to: query.setdefault("NoteDate", {})["$lte"] = to
    rows = list(col("notes").find(query, {"_id": 0}).sort([("NoteDate", DESCENDING), ("Id", DESCENDING)]))
    return JSONResponse(content=rows)

@app.post("/api/notes")
async def post_notes(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    new_id = next_id("notes")
    col("notes").insert_one({"Id": new_id, "NoteDate": b.get("NoteDate"), "NoteText": b.get("NoteText", ""), "NoteDescription": b.get("NoteDescription", "")})
    return ok()

@app.put("/api/notes/{note_id}")
async def put_notes(note_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    col("notes").update_one({"Id": note_id}, {"$set": {"NoteDate": b.get("NoteDate"), "NoteText": b.get("NoteText", ""), "NoteDescription": b.get("NoteDescription", "")}})
    return ok()

@app.delete("/api/notes/{note_id}")
async def delete_notes(note_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("notes").delete_one({"Id": note_id})
    return ok()

# ─────────────────────────────────────────────
#  FOLLOWUPS
# ─────────────────────────────────────────────
def get_user_from_request(request: Request):
    """Extracts the current logged-in user from the Authorization: Bearer
    header the frontend's api() helper already sends on every call, reusing
    the same session_token lookup Renu Contacts uses for its query-param
    version. Returns None if there's no valid session."""
    auth = request.headers.get("authorization", "")
    token = auth[7:] if auth.lower().startswith("bearer ") else ""
    return verify_user_token(token)

@app.get("/api/followups")
async def get_followups():
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    rows = list(col("followups").find({}, {"_id": 0}).sort([("IsAddressed", ASCENDING), ("FollowupDate", ASCENDING), ("Id", ASCENDING)]))
    return JSONResponse(content=rows)

@app.post("/api/followups")
async def post_followups(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    new_id = next_id("followups")
    user = get_user_from_request(request)
    col("followups").insert_one({
        "Id": new_id,
        "FollowupDate": b.get("FollowupDate"),
        "FollowupTime": b.get("FollowupTime") or "09:00",
        "Priority":     b.get("Priority", ""),
        "FollowupText": b.get("FollowupText", ""),
        "IsAddressed":  0,
        "CreatedBy":    user.get("username") if user else None,
        "SnoozedUntil": None,
    })
    return ok()


# ─────────────────────────────────────────────
#  CONTACTS
# ─────────────────────────────────────────────

@app.get("/api/contacts")
async def get_contacts(
    search: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    limit: int = Query(50, ge=1, le=200),
    user: Optional[str] = Query(None)
):
    if not await ensure_db(): return err("Database not connected", 503)
    query = {}
    if search:
        rgx = {"$regex": search, "$options": "i"}
        query["$or"] = [{"Name": rgx}, {"Phone": rgx}, {"Place": rgx}]
    if category and category != "all":
        query["Category"] = category
    skip = (page - 1) * limit
    total = shared_col("contacts").count_documents(query)
    rows = list(shared_col("contacts").find(query, {"_id": 0})
                .sort("Name", 1).skip(skip).limit(limit))
    return JSONResponse(content={"total": total, "page": page, "limit": limit, "rows": rows})

@app.post("/api/contacts")
async def save_contact(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    b.pop("_id", None)
    contact_id = b.get("Id")
    if contact_id:
        # Update existing
        shared_col("contacts").update_one({"Id": contact_id}, {"$set": b})
    else:
        # Check duplicate phone
        phone = b.get("Phone", "").strip()
        if phone:
            existing = shared_col("contacts").find_one({"Phone": phone}, {"_id": 0})
            if existing:
                return err(f"Phone {phone} already exists for {existing.get('Name','')}", 409)
        new_id = next_id("contacts")
        b["Id"] = new_id
        shared_col("contacts").insert_one(b)
    return ok({"Id": b.get("Id")})

@app.delete("/api/contacts/{contact_id}")
async def delete_contact(contact_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    shared_col("contacts").delete_one({"Id": contact_id})
    return ok()

# ── Renu Contacts — separate feature, separate collection, Rio-only (not
# shared with Rainbow the way the main Contacts tab is) ────────────────
@app.get("/api/renu-contacts")
async def get_renu_contacts(
    search: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    limit: int = Query(50, ge=1, le=200),
):
    if not await ensure_db(): return err("Database not connected", 503)
    query = {}
    if search:
        rgx = {"$regex": search, "$options": "i"}
        query["$or"] = [{"Name": rgx}, {"Phone": rgx}, {"Place": rgx}, {"Details": rgx}]
    skip = (page - 1) * limit
    total = col("renu_contacts").count_documents(query)
    rows = list(col("renu_contacts").find(query, {"_id": 0})
                .sort("Name", 1).skip(skip).limit(limit))
    return JSONResponse(content={"total": total, "page": page, "limit": limit, "rows": rows})

@app.post("/api/renu-contacts")
async def save_renu_contact(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    b.pop("_id", None)
    contact_id = b.get("Id")
    if contact_id:
        col("renu_contacts").update_one({"Id": contact_id}, {"$set": b})
    else:
        phone = (b.get("Phone") or "").strip()
        if phone:
            existing = col("renu_contacts").find_one({"Phone": phone}, {"_id": 0})
            if existing:
                return err(f"Phone {phone} already exists for {existing.get('Name','')}", 409)
        new_id = next_id("renu_contacts")
        b["Id"] = new_id
        col("renu_contacts").insert_one(b)
    return ok({"Id": b.get("Id")})

@app.delete("/api/renu-contacts/{contact_id}")
async def delete_renu_contact(contact_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("renu_contacts").delete_one({"Id": contact_id})
    return ok()

# -- Bonus Details - the festival bonus paid to each person, and the sweets given with it.
# One collection per company (Rio and Rainbow keep their own lists, like Renu Contacts). The checks are done HERE too, so a wrong value can never be stored.
_BONUS_QTY = (0.25, 0.5)
def _bonus_clean(b: dict):
    """returns (document, None) or (None, 'what is wrong')"""
    name = str(b.get("Name") or "").strip()
    dept = str(b.get("Department") or "").strip()
    date = str(b.get("Date") or "").strip()[:10]
    if not name: return None, "Name is required"
    if not dept: return None, "Department is required"
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date): return None, "Date is required"
    try: amount = round(float(b.get("Amount")), 2)
    except (TypeError, ValueError): return None, "Amount must be a number"
    if amount < 0: return None, "Amount cannot be negative"
    sweets = "Yes" if str(b.get("Sweets") or "No").strip().lower() == "yes" else "No"
    qty = 0.0
    if sweets == "Yes":                                    # the quantity only counts when sweets were given; it must be one of the allowed values
        try: qty = float(b.get("SweetQty"))
        except (TypeError, ValueError): return None, "Sweet quantity must be 0.25 or 0.5"
        if qty not in _BONUS_QTY: return None, "Sweet quantity must be 0.25 or 0.5"
    status = "Pending" if str(b.get("Status") or "").strip().lower() == "pending" else "Paid"
    return {"Name": name, "Department": dept, "Date": date, "Amount": amount, "Sweets": sweets, "SweetQty": qty,
            "Occasion": str(b.get("Occasion") or "").strip()[:40], "Mode": str(b.get("Mode") or "").strip()[:20], "Status": status,
            "Description": str(b.get("Description") or "").strip()[:300]}, None

@app.get("/api/bonus-details")
async def get_bonus_details():
    if not await ensure_db(): return err("Database not connected", 503)
    rows = list(col("bonus_details").find({}, {"_id": 0}).sort([("Date", -1), ("Id", -1)]))
    return JSONResponse(content={"rows": rows})

@app.post("/api/bonus-details")
async def save_bonus_detail(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    doc, why = _bonus_clean(b if isinstance(b, dict) else {})
    if why: return err(why, 400)
    who = str(b.get("AddedBy") or "").strip()[:40]
    stamp = datetime.now().isoformat(timespec="seconds")
    bid = b.get("Id")
    if bid not in (None, "", 0):
        try: bid = int(bid)
        except (TypeError, ValueError): return err("Bad Id", 400)
        if not col("bonus_details").find_one({"Id": bid}, {"_id": 0}): return err("Entry not found", 404)
        doc["UpdatedBy"], doc["UpdatedAt"] = who, stamp
        col("bonus_details").update_one({"Id": bid}, {"$set": doc})
    else:
        bid = next_id("bonus_details")
        doc["Id"], doc["AddedBy"], doc["AddedAt"] = bid, who, stamp
        col("bonus_details").insert_one(doc)
    return ok({"Id": bid})

@app.post("/api/bonus-details/import")
async def import_bonus_details(request: Request):
    """The Excel / CSV import of the Bonus Details sheet. Every row is checked again here with the same rules as one entry.
    A row WITH an Id is a saved entry: when it differs from the saved one it is UPDATED (only when the request says updateExisting), when it does not differ it is counted as unchanged,
    and an Id that does not exist, or is used twice in the file, is reported. A row WITHOUT an Id is a new entry: one that already exists (same name, department, date, amount and
    occasion) is skipped as a duplicate, so importing the same file twice adds nothing. Invalid rows are reported with their row number and skipped."""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    rows = b.get("rows") if isinstance(b, dict) else None
    if not isinstance(rows, list) or not rows: return err("There are no rows to import", 400)
    if len(rows) > 2000: return err("Import at most 2000 rows at a time", 400)
    update_ok = bool(b.get("updateExisting"))
    who = str(b.get("AddedBy") or "").strip()[:40]
    stamp = datetime.now().isoformat(timespec="seconds")
    key = lambda d: (d["Name"].lower(), d["Department"].lower(), d["Date"], round(float(d["Amount"]), 2), (d.get("Occasion") or "").lower())
    by_id, seen = {}, {}
    for d in col("bonus_details").find({}, {"_id": 0}):
        try: by_id[int(d["Id"])] = d; seen[key(d)] = int(d["Id"])
        except (KeyError, TypeError, ValueError): pass
    docs, errors, touched = [], [], set()
    dup = updated = unchanged = skipped_changes = 0
    for i, r in enumerate(rows):
        n = r.get("Row") if isinstance(r, dict) and isinstance(r.get("Row"), int) else i + 1
        doc, why = _bonus_clean(r if isinstance(r, dict) else {})
        if why: errors.append({"row": n, "error": why}); continue
        rid = r.get("Id") if isinstance(r, dict) else None
        if rid not in (None, "", 0):
            try: rid = int(rid)
            except (TypeError, ValueError): errors.append({"row": n, "error": "ID must be a number"}); continue
            ex = by_id.get(rid)
            if ex is None: errors.append({"row": n, "error": f"ID {rid} does not exist (it was deleted, or it belongs to the other company)"}); continue
            if rid in touched: errors.append({"row": n, "error": f"ID {rid} appears twice in the file"}); continue
            touched.add(rid)
            if all(ex.get(f) == v for f, v in doc.items()): unchanged += 1; continue          # nothing differs: nothing to do
            if not update_ok: skipped_changes += 1; continue
            k = key(doc)
            if seen.get(k, rid) != rid: errors.append({"row": n, "error": f"The changed row would be the same as the saved entry ID {seen[k]}"}); continue
            doc["UpdatedBy"], doc["UpdatedAt"] = who, stamp
            col("bonus_details").update_one({"Id": rid}, {"$set": doc})
            seen.pop(key(ex), None); seen[k] = rid; by_id[rid] = dict(ex, **doc); updated += 1
            continue
        k = key(doc)
        if k in seen: dup += 1; continue
        seen[k] = -1
        doc["Id"], doc["AddedBy"], doc["AddedAt"] = next_id("bonus_details"), who, stamp
        docs.append(doc)
    if docs: col("bonus_details").insert_many(docs)
    return ok({"added": len(docs), "updated": updated, "unchanged": unchanged, "duplicates": dup, "skippedChanges": skipped_changes, "errorCount": len(errors), "errors": errors[:200]})

@app.delete("/api/bonus-details/{bonus_id}")
async def delete_bonus_detail(bonus_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("bonus_details").delete_one({"Id": bonus_id})
    return ok()

# -- Track Umbrella Stitching - the stitching jobs given to each tailor, the stitching charges, and the stock of frames and stands.
# Collections (one set per company, like Bonus Details): umbrella_stitching (jobs), stitching_rates (products + stand types with their rates),
# stitching_stock (stock entries typed in), stitching_items (extra stock items that are not frames or stands).
# A job keeps the rates that applied when it was saved, so changing a rate later never changes an old job (the Charges tab can re-apply the current rates on request).
_STITCH_DEFAULT_PRODUCTS = ("Umbrella", "Canopy")
_STITCH_DEFAULT_STANDS = ("MS Stand", "Tripod Stand")
_STITCH_DEFAULT_CANOPY_SIZES = ("Size 1", "Size 2")

def _stitch_num(x):
    try: return max(0.0, round(float(x), 2))
    except (TypeError, ValueError): return 0.0

def _stitch_rates():
    d = col("stitching_rates").find_one({"Key": "main"}, {"_id": 0}) or {}
    prods, stands = [], []
    psrc = d.get("Products") if isinstance(d.get("Products"), list) else [{"Name": n, "Rate": d.get(n)} for n in _STITCH_DEFAULT_PRODUCTS]      # older saves: Umbrella / Canopy keys
    for p in psrc:
        p = p if isinstance(p, dict) else {}
        nm = str(p.get("Name") or "").strip()[:40]
        if not nm or nm.lower() in [x["Name"].lower() for x in prods]: continue
        zsrc = p.get("Sizes")
        if not isinstance(zsrc, list) and nm.lower() == "canopy":                      # the canopy comes in two sizes; both start with the canopy rate until they are changed
            zsrc = [{"Name": n, "Rate": p.get("Rate")} for n in _STITCH_DEFAULT_CANOPY_SIZES]
        sizes = []
        for z in (zsrc if isinstance(zsrc, list) else []):
            zn = str((z or {}).get("Name") or "").strip()[:40]
            if zn and zn.lower() not in [x["Name"].lower() for x in sizes]: sizes.append({"Name": zn, "Rate": _stitch_num((z or {}).get("Rate"))})
        prods.append({"Name": nm, "Rate": _stitch_num(p.get("Rate")), "Sizes": sizes})
    ssrc = []                                                                         # stands are not stitched (they come ready-made): no stand types any more
    for t in ssrc:
        nm = str((t or {}).get("Type") or "").strip()[:40]
        if nm and nm.lower() not in [x["Type"].lower() for x in stands]: stands.append({"Type": nm, "Rate": _stitch_num((t or {}).get("Rate"))})
    return {"Products": prods, "StandTypes": stands}

def _stitch_find(lst, key, name):
    """the canonical entry of lst whose key equals name (any letter case), or None"""
    n = str(name or "").strip().lower()
    for x in lst:
        if x[key].lower() == n: return x
    return None

def _stitch_apply(product, size, stand, stand_type, rates):
    """(rate per piece, stand rate per piece) taken from the current rate list. A product with sizes is charged by its size."""
    p = _stitch_find(rates["Products"], "Name", product)
    rate = 0.0
    if p:
        if p["Sizes"]:
            z = _stitch_find(p["Sizes"], "Name", size)
            rate = z["Rate"] if z else 0.0
        else: rate = p["Rate"]
    s = _stitch_find(rates["StandTypes"], "Type", stand_type) if stand == "Yes" else None
    return rate, (s["Rate"] if s else 0.0)

def _stitch_frame_name(product, size):
    return product + ((" " + size) if size else "") + " Frames"

def _stitch_custom_items():
    d = col("stitching_items").find_one({"Key": "main"}, {"_id": 0}) or {}
    out = []
    for n in (d.get("Custom") if isinstance(d.get("Custom"), list) else []):
        n = str(n or "").strip()[:40]
        if n and n.lower() not in [x.lower() for x in out]: out.append(n)
    return out

def _stitch_items(rates=None):
    """every stock item: the frames of each product (of each size, for a product with sizes), each stand type, and the extra items"""
    rates = rates or _stitch_rates()
    items = []
    for p in rates["Products"]:
        if p["Sizes"]:
            items += [{"Name": _stitch_frame_name(p["Name"], z["Name"]), "Kind": "frames", "Of": p["Name"], "Size": z["Name"]} for z in p["Sizes"]]
            legacy = _stitch_frame_name(p["Name"], "")                                  # frames typed in before the product had sizes stay visible while they have entries
            if col("stitching_stock").find_one({"Item": legacy}, {"_id": 0}): items.append({"Name": legacy, "Kind": "frames", "Of": p["Name"], "Size": ""})
        else:
            items.append({"Name": _stitch_frame_name(p["Name"], ""), "Kind": "frames", "Of": p["Name"], "Size": ""})
    items += [{"Name": s["Type"], "Kind": "stand", "Of": s["Type"], "Size": ""} for s in rates["StandTypes"]]
    items += [{"Name": n, "Kind": "custom", "Of": "", "Size": ""} for n in _stitch_custom_items()]
    return items

def _stitch_clean(b: dict, rates: dict):
    date = str(b.get("Date") or "").strip()[:10]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date): return None, "Date is required"
    p = _stitch_find(rates["Products"], "Name", b.get("Product"))
    if not p: return None, "Choose the product (add it in the Charges tab first)"
    size = ""
    if p["Sizes"]:
        z = _stitch_find(p["Sizes"], "Name", b.get("Size"))
        if not z: return None, "Choose the size of " + p["Name"]
        size = z["Name"]
    tailor = str(b.get("Tailor") or "").strip()[:60]
    if not tailor: return None, "Name of the tailor is required"
    job = str(b.get("JobName") or "").strip()[:100]
    if not job: return None, "Job name is required"
    try: qty = int(float(b.get("Quantity")))
    except (TypeError, ValueError): return None, "Quantity must be a number"
    if qty <= 0: return None, "Quantity must be more than 0"
    try: frames = int(float(b.get("FramesTaken") or 0))
    except (TypeError, ValueError): return None, "Frames taken must be a number"
    if frames < 0: return None, "Frames taken cannot be negative"
    stand = "No"                                                                       # no stands in the stitching jobs any more
    stype = ""
    if stand == "Yes":
        s = _stitch_find(rates["StandTypes"], "Type", b.get("StandType"))
        if not s: return None, "Choose the stand type (add it in the Charges tab first)"
        stype = s["Type"]
    return {"Date": date, "Product": p["Name"], "Size": size, "Tailor": tailor, "JobName": job, "Quantity": qty, "FramesTaken": frames,
            "Stand": stand, "StandType": stype}, None

def _stitch_amount(doc):
    return round(doc["Quantity"] * (doc.get("ProductRate", 0.0) + doc.get("StandRate", 0.0)), 2)

def _stitch_safe(fn):
    """a failure inside a stitching route comes back as a readable message (the page shows it) and is written to the server log, instead of a bare HTTP 500"""
    import functools, traceback
    @functools.wraps(fn)
    async def wrapper(*a, **k):
        try:
            return await fn(*a, **k)
        except Exception as e:
            try: traceback.print_exc()
            except Exception: pass
            return err("Server error in " + fn.__name__ + ": " + type(e).__name__ + ": " + str(e)[:200], 500)
    return wrapper

@app.get("/api/stitching")
@_stitch_safe
async def get_stitching():
    if not await ensure_db(): return err("Database not connected", 503)
    rows = list(col("umbrella_stitching").find({}, {"_id": 0}).sort([("Date", -1), ("Id", -1)]))
    return JSONResponse(content={"rows": rows, "rates": _stitch_rates(), "tailors": _stitch_all_tailors()})

@app.post("/api/stitching")
@_stitch_safe
async def save_stitching(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    rates = _stitch_rates()
    doc, why = _stitch_clean(b if isinstance(b, dict) else {}, rates)
    if why: return err(why, 400)
    who = str(b.get("AddedBy") or "").strip()[:40]
    stamp = datetime.now().isoformat(timespec="seconds")
    hit = _stitch_find([{"n": x} for x in _stitch_all_tailors()], "n", doc["Tailor"])      # a tailor typed by an older page is added to the list
    if hit: doc["Tailor"] = hit["n"]
    else: col("stitching_tailors").update_one({"Key": "main"}, {"$set": {"Key": "main", "Tailors": _stitch_tailors() + [doc["Tailor"]]}}, upsert=True)
    sid = b.get("Id")
    if sid not in (None, "", 0):
        try: sid = int(sid)
        except (TypeError, ValueError): return err("Bad Id", 400)
        old = col("umbrella_stitching").find_one({"Id": sid}, {"_id": 0})
        if not old: return err("Entry not found", 404)
        if old.get("Product") == doc["Product"] and old.get("Size", "") == doc["Size"] and old.get("StandType", "") == doc["StandType"] and old.get("Stand") == doc["Stand"]:
            doc["ProductRate"], doc["StandRate"] = old.get("ProductRate", 0.0), old.get("StandRate", 0.0)      # same kind of job: keep the rates it was saved with
        else:
            doc["ProductRate"], doc["StandRate"] = _stitch_apply(doc["Product"], doc["Size"], doc["Stand"], doc["StandType"], rates)
        doc["Amount"] = _stitch_amount(doc)
        doc["UpdatedBy"], doc["UpdatedAt"] = who, stamp
        col("umbrella_stitching").update_one({"Id": sid}, {"$set": doc})
    else:
        sid = next_id("umbrella_stitching")
        doc["ProductRate"], doc["StandRate"] = _stitch_apply(doc["Product"], doc["Size"], doc["Stand"], doc["StandType"], rates)
        doc["Amount"] = _stitch_amount(doc)
        doc["Id"], doc["AddedBy"], doc["AddedAt"] = sid, who, stamp
        col("umbrella_stitching").insert_one(doc)
    return ok({"Id": sid, "Amount": doc["Amount"]})

@app.delete("/api/stitching/{stitch_id}")
@_stitch_safe
async def delete_stitching(stitch_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("umbrella_stitching").delete_one({"Id": stitch_id})
    return ok()

def _stitch_list(b, key, namekey):
    """the rows of a posted list: [(name, rate or None, old name, the row itself)], and an error text"""
    out, seen = [], set()
    for t in (b.get(key) if isinstance(b.get(key), list) else []):
        t = t if isinstance(t, dict) else {}
        nm = str(t.get(namekey) or "").strip()[:40]
        if not nm: continue
        if nm.lower() in seen: return None, "'" + nm + "' is listed twice"
        seen.add(nm.lower())
        out.append((nm, t.get("Rate"), str(t.get("Old") or "").strip(), t))
    return out, None

@app.post("/api/stitching-rates")
@_stitch_safe
async def save_stitching_rates(request: Request):
    """products (with their sizes, when a product comes in sizes) and stand types, with their rates. A row that carries "Old" (its name before) is a RENAME: the jobs and the
    stock entries are renamed with it. A product, size or stand type that is no longer listed can only go when no job and no stock entry uses it."""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    b = b if isinstance(b, dict) else {}
    prods, why = _stitch_list(b, "Products", "Name")
    if why: return err("Product " + why, 400)
    stands = []                                                                        # stand types are no longer kept; whatever the page sends is ignored
    if not prods: return err("Keep at least one product", 400)
    sizes_of = {}
    for nm, _r, _o, raw in prods:
        zs, why = _stitch_list(raw, "Sizes", "Name")
        if why: return err("Size " + why + " (" + nm + ")", 400)
        sizes_of[nm] = zs
    for nm, rt, _o, _raw in prods + stands + [z for zs in sizes_of.values() for z in zs]:
        try:
            if float(rt if rt not in (None, "") else 0) < 0: raise ValueError
        except (TypeError, ValueError): return err("The rate of '" + nm + "' must be a number (0 or more)", 400)
    old = _stitch_rates()
    new_items = []
    for nm, _r, _o, _raw in prods:
        new_items += [_stitch_frame_name(nm, z[0]) for z in sizes_of[nm]] if sizes_of[nm] else [_stitch_frame_name(nm, "")]
    new_items += [n for n, _r, _o, _raw in stands]
    if len({x.lower() for x in new_items}) != len(new_items): return err("A product, size or stand type has the same name as another item", 400)
    custom = [c.lower() for c in _stitch_custom_items()]
    clash = [x for x in new_items if x.lower() in custom]
    if clash: return err("'" + clash[0] + "' is already an extra stock item - rename or delete that item first", 400)
    # what stays (maybe under a new name) and what goes
    pmap, kept_p = {}, set()                                   # old product name -> (new name, {old size: new size}, old product)
    for nm, _r, o, _raw in prods:
        src = _stitch_find(old["Products"], "Name", o if o else nm)
        if src and src["Name"] not in kept_p:
            kept_p.add(src["Name"]); smap, kept_s = {}, set()
            for zn, _zr, zo, _zraw in sizes_of[nm]:
                zsrc = _stitch_find(src["Sizes"], "Name", zo if zo else zn)
                if zsrc and zsrc["Name"] not in kept_s: kept_s.add(zsrc["Name"]); smap[zsrc["Name"]] = zn
            pmap[src["Name"]] = (nm, smap, src)
    sren, kept_t = {}, set()
    for nm, _r, o, _raw in stands:
        src = _stitch_find(old["StandTypes"], "Type", o if o else nm)
        if src and src["Type"] not in kept_t:
            kept_t.add(src["Type"])
            if src["Type"] != nm: sren[src["Type"]] = nm
    def used_stock(*names): return any(col("stitching_stock").find_one({"Item": n}, {"_id": 0}) for n in names)
    for p in old["Products"]:
        if p["Name"] not in pmap:
            if col("umbrella_stitching").find_one({"Product": p["Name"]}, {"_id": 0}) or used_stock(_stitch_frame_name(p["Name"], ""), *[_stitch_frame_name(p["Name"], z["Name"]) for z in p["Sizes"]]):
                return err("'" + p["Name"] + "' cannot be removed: jobs or stock entries use it", 400)
        else:
            for z in p["Sizes"]:
                if z["Name"] not in pmap[p["Name"]][1] and (col("umbrella_stitching").find_one({"Product": p["Name"], "Size": z["Name"]}, {"_id": 0}) or used_stock(_stitch_frame_name(p["Name"], z["Name"]))):
                    return err("Size '" + z["Name"] + "' of '" + p["Name"] + "' cannot be removed: jobs or stock entries use it", 400)
    for t in old["StandTypes"]:
        if t["Type"] not in kept_t and (col("umbrella_stitching").find_one({"StandType": t["Type"]}, {"_id": 0}) or used_stock(t["Type"])):
            return err("'" + t["Type"] + "' cannot be removed: jobs or stock entries use it", 400)
    # renames follow into the jobs and the stock; every entry is changed ONCE from its original name, so swapped names cannot collide
    fmap = {}
    for oname, (nname, smap, _src) in pmap.items():
        fmap[_stitch_frame_name(oname, "")] = _stitch_frame_name(nname, "")
        for so, sn in smap.items(): fmap[_stitch_frame_name(oname, so)] = _stitch_frame_name(nname, sn)
    fmap.update(sren)
    for s in list(col("stitching_stock").find({}, {"_id": 0})):
        if fmap.get(s.get("Item"), s.get("Item")) != s.get("Item"): col("stitching_stock").update_one({"Id": s["Id"]}, {"$set": {"Item": fmap[s["Item"]]}})
    for j in list(col("umbrella_stitching").find({}, {"_id": 0})):
        ch = {}
        m = pmap.get(j.get("Product"))
        if m:
            if m[0] != j["Product"]: ch["Product"] = m[0]
            if j.get("Size") in m[1] and m[1][j["Size"]] != j["Size"]: ch["Size"] = m[1][j["Size"]]
        if j.get("StandType") in sren: ch["StandType"] = sren[j["StandType"]]
        if ch: col("umbrella_stitching").update_one({"Id": j["Id"]}, {"$set": ch})
    doc = {"Key": "main", "Products": [{"Name": n, "Rate": _stitch_num(r), "Sizes": [{"Name": zn, "Rate": _stitch_num(zr)} for zn, zr, _zo, _zraw in sizes_of[n]]} for n, r, _o, _raw in prods],
           "StandTypes": [{"Type": n, "Rate": _stitch_num(r)} for n, r, _o, _raw in stands]}
    col("stitching_rates").update_one({"Key": "main"}, {"$set": doc}, upsert=True)
    return ok({"rates": _stitch_rates(), "items": _stitch_items()})

@app.post("/api/stitching-recalc")
@_stitch_safe
async def recalc_stitching(request: Request):
    """re-apply the CURRENT rate list to the given jobs (ids), or to every job when ids is empty"""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    ids = [int(x) for x in (b.get("ids") or []) if str(x).lstrip("-").isdigit()] if isinstance(b, dict) else []
    rates = _stitch_rates()
    q = {"Id": {"$in": ids}} if ids else {}
    n = 0
    for r in list(col("umbrella_stitching").find(q, {"_id": 0})):
        pr, sr = _stitch_apply(r.get("Product"), r.get("Size", ""), r.get("Stand"), r.get("StandType"), rates)
        pp = _stitch_find(rates["Products"], "Name", r.get("Product"))
        if pp and pp["Sizes"] and not r.get("Size"): pr = r.get("ProductRate", 0.0)      # a job saved before the product had sizes keeps the rate it has
        amt = round(int(r.get("Quantity") or 0) * (pr + sr), 2)
        col("umbrella_stitching").update_one({"Id": r["Id"]}, {"$set": {"ProductRate": pr, "StandRate": sr, "Amount": amt}})
        n += 1
    return ok({"updated": n})

# -- Tailors: the list of tailors of Track Umbrella Stitching (the "Add Tailor" button). Names already used by jobs are part of the list too.
def _stitch_tailors():
    d = col("stitching_tailors").find_one({"Key": "main"}, {"_id": 0}) or {}
    out = []
    for n in (d.get("Tailors") if isinstance(d.get("Tailors"), list) else []):
        n = str(n or "").strip()[:60]
        if n and n.lower() not in [x.lower() for x in out]: out.append(n)
    return out

def _stitch_all_tailors():
    out = _stitch_tailors()
    for r in col("umbrella_stitching").find({}, {"_id": 0}):
        n = str(r.get("Tailor") or "").strip()
        if n and n.lower() not in [x.lower() for x in out]: out.append(n)
    return sorted(out, key=lambda x: x.lower())

@app.post("/api/stitching-tailors")
@_stitch_safe
async def save_stitching_tailors(request: Request):
    """add / rename (row carries "Old") / remove tailors. A rename follows into the jobs; a tailor that jobs use cannot be removed."""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    b = b if isinstance(b, dict) else {}
    rows, why = _stitch_list(b, "Tailors", "Name")
    if why: return err("Tailor " + why, 400)
    old = _stitch_all_tailors()
    keep, ren = set(), {}
    for nm, _r, o, _raw in rows:
        src = _stitch_find([{"n": x} for x in old], "n", o if o else nm)
        if src and src["n"] not in keep:
            keep.add(src["n"])
            if src["n"] != nm: ren[src["n"]] = nm
    for g in [x for x in old if x not in keep]:
        if col("umbrella_stitching").find_one({"Tailor": g}, {"_id": 0}): return err("'" + g + "' has stitching jobs and cannot be removed", 400)
    for j in list(col("umbrella_stitching").find({}, {"_id": 0})):
        if j.get("Tailor") in ren: col("umbrella_stitching").update_one({"Id": j["Id"]}, {"$set": {"Tailor": ren[j["Tailor"]]}})
    col("stitching_tailors").update_one({"Key": "main"}, {"$set": {"Key": "main", "Tailors": [n for n, _r, _o, _raw in rows]}}, upsert=True)
    return ok({"tailors": _stitch_all_tailors()})

# -- Stock: what is in stock of each item. Entries typed in here (Stock In / Adjustment); what the jobs use (Frames Taken, one stand per piece) is taken from the jobs by the page.
@app.get("/api/stitching-stock")
@_stitch_safe
async def get_stitching_stock():
    if not await ensure_db(): return err("Database not connected", 503)
    rows = list(col("stitching_stock").find({}, {"_id": 0}).sort([("Date", -1), ("Id", -1)]))
    return JSONResponse(content={"rows": rows, "items": _stitch_items()})

@app.post("/api/stitching-stock")
@_stitch_safe
async def save_stitching_stock(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    b = b if isinstance(b, dict) else {}
    date = str(b.get("Date") or "").strip()[:10]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date): return err("Date is required", 400)
    it = _stitch_find(_stitch_items(), "Name", b.get("Item"))
    if not it: return err("Choose the item", 400)
    kind = "Adjust" if str(b.get("Type") or "").strip().lower().startswith("adj") else "In"
    try: qty = int(float(b.get("Qty")))
    except (TypeError, ValueError): return err("Quantity must be a number", 400)
    if kind == "In" and qty <= 0: return err("Stock In quantity must be more than 0", 400)
    if kind == "Adjust" and qty == 0: return err("Adjustment cannot be 0 (use a minus number to reduce the stock)", 400)
    if abs(qty) > 10000000: return err("Quantity is too large", 400)
    note = str(b.get("Note") or "").strip()[:120]
    try: sid = int(b.get("Id") or 0)
    except (TypeError, ValueError): sid = 0
    if sid:                                                                         # edit an entry that was typed in before
        if not col("stitching_stock").find_one({"Id": sid}, {"_id": 0}): return err("That stock entry was not found - the list is refreshed", 404)
        col("stitching_stock").update_one({"Id": sid}, {"$set": {"Date": date, "Item": it["Name"], "Type": kind, "Qty": qty, "Note": note,
                                                                 "EditedBy": str(b.get("AddedBy") or "").strip()[:40], "EditedAt": datetime.now().isoformat(timespec="seconds")}})
        return ok({"Id": sid})
    doc = {"Id": next_id("stitching_stock"), "Date": date, "Item": it["Name"], "Type": kind, "Qty": qty,
           "Note": note, "AddedBy": str(b.get("AddedBy") or "").strip()[:40],
           "AddedAt": datetime.now().isoformat(timespec="seconds")}
    col("stitching_stock").insert_one(doc)
    return ok({"Id": doc["Id"]})

@app.delete("/api/stitching-stock/{stock_id}")
@_stitch_safe
async def delete_stitching_stock(stock_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("stitching_stock").delete_one({"Id": stock_id})
    return ok()

@app.post("/api/stitching-items")
@_stitch_safe
async def save_stitching_items(request: Request):
    """the EXTRA stock items (anything that is not the frames of a product or a stand type): add, rename (row carries "Old"), remove (only without stock entries)"""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    b = b if isinstance(b, dict) else {}
    rows, why = _stitch_list(b, "Custom", "Name")
    if why: return err("Item " + why, 400)
    rates = _stitch_rates()
    linked = [x["Name"].lower() for x in _stitch_items(rates) if x["Kind"] != "custom"]
    for nm, _r, _o, _raw in rows:
        if nm.lower() in linked: return err("'" + nm + "' is the name of a frames or stand item that already exists (managed in the Charges tab)", 400)
    old = _stitch_custom_items()
    keep, ren = set(), {}
    for nm, _r, o, _raw in rows:
        src = _stitch_find([{"n": x} for x in old], "n", o if o else nm)
        if src:
            keep.add(src["n"])
            if src["n"] != nm: ren[src["n"]] = nm
    for g in [x for x in old if x not in keep]:
        if col("stitching_stock").find_one({"Item": g}, {"_id": 0}): return err("'" + g + "' has stock entries: delete those entries first", 400)
    for a, c in ren.items(): col("stitching_stock").update_many({"Item": a}, {"$set": {"Item": c}})
    col("stitching_items").update_one({"Key": "main"}, {"$set": {"Key": "main", "Custom": [n for n, _r, _o, _raw in rows]}}, upsert=True)
    return ok({"items": _stitch_items(rates)})

# ── Debt & Loan — personal money lent to / borrowed from friends.
# Own, separate login here (not the main rio_users accounts) - a single
# set of credentials, auto-created on first run by ensure_default_debt_loan_auth.
def verify_debt_loan_token(token: str):
    if not token:
        return None
    acct = col("debt_loan_auth").find_one({"session_token": token}, {"_id": 0})
    return acct

@app.post("/api/debt-loan/login")
async def debt_loan_login(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    username = (b.get("username") or "").strip().lower()
    password = (b.get("password") or "").strip()
    if not username or not password:
        return err("Username and password required", 400)
    acct = col("debt_loan_auth").find_one({"username": username})
    if not acct or not verify_password(password, acct["password"]):
        return err("Invalid username or password", 401)
    token = secrets.token_hex(32)
    col("debt_loan_auth").update_one({"username": username}, {"$set": {"session_token": token}})
    return JSONResponse(content={"ok": True, "username": username, "token": token})

@app.post("/api/debt-loan/change-password")
async def debt_loan_change_password(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    token = (b.get("token") or "").strip()
    old_password = (b.get("old_password") or "").strip()
    new_password = (b.get("new_password") or "").strip()
    acct = verify_debt_loan_token(token)
    if not acct:
        return err("Session expired. Please log in again.", 401)
    if not verify_password(old_password, acct["password"]):
        return err("Current password is incorrect", 401)
    if len(new_password) < 6:
        return err("New password must be at least 6 characters", 400)
    col("debt_loan_auth").update_one(
        {"username": acct["username"]},
        {"$set": {"password": hash_password(new_password)}}
    )
    return ok()

# Two collections: members (the people), transactions (each amount
# given/taken/returned, referencing a member by Id). Rio-only, not
# shared with Rainbow. Balances are never stored directly — always
# computed live from the transaction history, so the numbers can't
# silently drift out of sync with reality.
@app.get("/api/debt-members")
async def get_debt_members(x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    members = list(col("debt_members").find({}, {"_id": 0}).sort("Name", 1))
    txns = list(col("debt_transactions").find({}, {"_id": 0}))
    balances = {}
    for t in txns:
        mid = t.get("MemberId")
        amt = float(t.get("Amount") or 0)
        bal = balances.get(mid, 0.0)
        ttype = t.get("Type")
        if ttype == "gave": bal += amt
        elif ttype == "returned_by_them": bal -= amt
        elif ttype == "took": bal -= amt
        elif ttype == "returned_by_me": bal += amt
        balances[mid] = bal
    for m in members:
        m["Balance"] = round(balances.get(m.get("Id"), 0.0), 2)
    return JSONResponse(content={"rows": members})

@app.post("/api/debt-members")
async def save_debt_member(request: Request, x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    b = await request.json()
    b.pop("_id", None)
    member_id = b.get("Id")
    if member_id:
        col("debt_members").update_one({"Id": member_id}, {"$set": b})
    else:
        name = (b.get("Name") or "").strip()
        if not name:
            return err("Name is required", 400)
        new_id = next_id("debt_members")
        b["Id"] = new_id
        col("debt_members").insert_one(b)
    return ok({"Id": b.get("Id")})

@app.delete("/api/debt-members/{member_id}")
async def delete_debt_member(member_id: int, x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    col("debt_members").delete_one({"Id": member_id})
    col("debt_transactions").delete_many({"MemberId": member_id})
    return ok()

@app.get("/api/debt-transactions")
async def get_debt_transactions(member_id: Optional[int] = Query(None), x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    query = {"MemberId": member_id} if member_id is not None else {}
    rows = list(col("debt_transactions").find(query, {"_id": 0}).sort("Date", -1))
    return JSONResponse(content={"rows": rows})

@app.post("/api/debt-transactions")
async def save_debt_transaction(request: Request, x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    b = await request.json()
    b.pop("_id", None)
    if not b.get("MemberId"):
        return err("MemberId is required", 400)
    if b.get("Type") not in ("gave", "returned_by_them", "took", "returned_by_me"):
        return err("Invalid transaction Type", 400)
    txn_id = b.get("Id")
    if txn_id:
        col("debt_transactions").update_one({"Id": txn_id}, {"$set": b})
    else:
        new_id = next_id("debt_transactions")
        b["Id"] = new_id
        col("debt_transactions").insert_one(b)
    return ok({"Id": b.get("Id")})

@app.delete("/api/debt-transactions/{txn_id}")
async def delete_debt_transaction(txn_id: int, x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    col("debt_transactions").delete_one({"Id": txn_id})
    return ok()

# ── Debt & Loan: Bank Loans — multiple separate loans taken from banks,
# each with its own monthly repayments (each repayment tagged with which
# member paid it) and its own "lent out to friends" balance, since money
# given to a friend can be sourced from a specific bank loan rather than
# your own money - see BankLoanId on debt_transactions below.
@app.get("/api/debt-bank-loans")
async def get_bank_loans(x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    loans = list(col("debt_bank_loans").find({}, {"_id": 0}).sort("DateTaken", -1))
    payments = list(col("debt_bank_loan_payments").find({}, {"_id": 0}))
    lent_out_txns = list(col("debt_transactions").find({"Source": "bank_loan"}, {"_id": 0}))
    repaid_by_loan = {}
    for p in payments:
        lid = p.get("BankLoanId")
        repaid_by_loan[lid] = repaid_by_loan.get(lid, 0.0) + float(p.get("Amount") or 0)
    lent_by_loan = {}
    for t in lent_out_txns:
        lid = t.get("BankLoanId")
        lent_by_loan[lid] = lent_by_loan.get(lid, 0.0) + float(t.get("Amount") or 0)
    for l in loans:
        principal = float(l.get("PrincipalAmount") or 0)
        repaid = round(repaid_by_loan.get(l.get("Id"), 0.0), 2)
        lent_out = round(lent_by_loan.get(l.get("Id"), 0.0), 2)
        # Outstanding must be measured against the TOTAL repayment (the
        # sum of every month's expected EMI, which includes interest when
        # the loan has any) - not the bare principal. Using bare principal
        # was the bug: once enough months are paid that repaid exceeds the
        # principal alone (which happens well before the loan is actually
        # finished whenever interest is involved), this went negative /
        # hit zero early, instead of tracking correctly to the real end.
        schedule = l.get("EMISchedule") or []
        total_repayment = sum(float(e.get("ExpectedAmount") or 0) for e in schedule) if schedule else principal
        l["RepaidToBank"] = repaid
        l["OutstandingToBank"] = round(max(total_repayment - repaid, 0), 2)
        l["LentOutToFriends"] = lent_out
        l["AvailableWithYou"] = round(principal - lent_out, 2)
    return JSONResponse(content={"rows": loans})

@app.post("/api/debt-bank-loans")
async def save_bank_loan(request: Request, x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    b = await request.json()
    b.pop("_id", None)
    loan_id = b.get("Id")
    if loan_id:
        col("debt_bank_loans").update_one({"Id": loan_id}, {"$set": b})
    else:
        name = (b.get("LoanName") or "").strip()
        if not name:
            return err("Loan name is required", 400)
        if not b.get("PrincipalAmount"):
            return err("Principal amount is required", 400)
        new_id = next_id("debt_bank_loans")
        b["Id"] = new_id
        col("debt_bank_loans").insert_one(b)
    return ok({"Id": b.get("Id")})

@app.delete("/api/debt-bank-loans/{loan_id}")
async def delete_bank_loan(loan_id: int, x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    col("debt_bank_loans").delete_one({"Id": loan_id})
    col("debt_bank_loan_payments").delete_many({"BankLoanId": loan_id})
    return ok()

@app.get("/api/debt-bank-loan-payments")
async def get_bank_loan_payments(loan_id: Optional[int] = Query(None), x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    query = {"BankLoanId": loan_id} if loan_id is not None else {}
    rows = list(col("debt_bank_loan_payments").find(query, {"_id": 0}).sort("Date", -1))
    return JSONResponse(content={"rows": rows})

@app.post("/api/debt-bank-loan-payments")
async def save_bank_loan_payment(request: Request, x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    b = await request.json()
    b.pop("_id", None)
    if not b.get("BankLoanId"):
        return err("BankLoanId is required", 400)
    if not b.get("Amount"):
        return err("Amount is required", 400)
    pay_id = b.get("Id")
    if pay_id:
        col("debt_bank_loan_payments").update_one({"Id": pay_id}, {"$set": b})
    else:
        new_id = next_id("debt_bank_loan_payments")
        b["Id"] = new_id
        col("debt_bank_loan_payments").insert_one(b)
    return ok({"Id": b.get("Id")})

@app.delete("/api/debt-bank-loan-payments/{payment_id}")
async def delete_bank_loan_payment(payment_id: int, x_debt_token: str = Header(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    if not verify_debt_loan_token(x_debt_token): return err("Not logged in", 401)
    col("debt_bank_loan_payments").delete_one({"Id": payment_id})
    return ok()

# ── Login Logs — audit trail of every successful login, recorded from
# within /api/auth/login itself. Tracks what's actually available from a
# server-side request: IP address, OS/browser (parsed from User-Agent -
# not a real "machine name", since browsers don't expose the device's
# actual hostname to web pages), and an approximate city from IP
# geolocation. See get_client_ip / parse_user_agent / get_ip_geolocation.
@app.get("/api/login-logs")
async def get_login_logs(
    username: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    limit: int = Query(50, ge=1, le=200),
):
    if not await ensure_db(): return err("Database not connected", 503)
    query = {}
    if username:
        query["Username"] = {"$regex": username, "$options": "i"}
    skip = (page - 1) * limit
    total = col("rio_login_logs").count_documents(query)
    rows = list(col("rio_login_logs").find(query, {"_id": 0})
                .sort("LoginTime", -1).skip(skip).limit(limit))
    return JSONResponse(content={"total": total, "page": page, "limit": limit, "rows": rows})

@app.get("/api/contacts/categories")
async def get_contact_categories():
    if not await ensure_db(): return err("Database not connected", 503)
    # Get custom categories + defaults
    custom = list(shared_col("contact_categories").find({}, {"_id": 0}).sort("Name", 1))
    defaults = [
        {"Name": "Customer", "Color": "#1565c0"},
        {"Name": "Vendor",   "Color": "#e65100"},
        {"Name": "Staff",    "Color": "#2e7d32"},
        {"Name": "Other",    "Color": "#6a1b9a"}
    ]
    # Merge: custom overrides defaults if same name
    custom_names = {c["Name"] for c in custom}
    merged = [d for d in defaults if d["Name"] not in custom_names] + custom
    merged.sort(key=lambda x: x["Name"])
    return JSONResponse(content=merged)

@app.post("/api/contacts/categories")
async def save_contact_category(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    name = b.get("Name", "").strip()
    if not name: return err("Category name required")
    color = b.get("Color", "#607d8b")
    shared_col("contact_categories").update_one(
        {"Name": name}, {"$set": {"Name": name, "Color": color}}, upsert=True)
    return ok()

@app.delete("/api/contacts/categories/{name}")
async def delete_contact_category(name: str):
    if not await ensure_db(): return err("Database not connected", 503)
    shared_col("contact_categories").delete_one({"Name": name})
    return ok()


@app.put("/api/followups/{fid}/address")
async def address_followup(fid: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("followups").update_one({"Id": fid}, {"$set": {"IsAddressed": 1}})
    return ok()

@app.put("/api/followups/{fid}/reopen")
async def reopen_followup(fid: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    new_date = b.get("FollowupDate") or datetime.now().strftime("%Y-%m-%d")
    col("followups").update_one({"Id": fid}, {"$set": {"IsAddressed": 0, "FollowupDate": new_date}})
    return ok()

@app.put("/api/followups/{fid}")
async def put_followup(fid: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    col("followups").update_one({"Id": fid}, {"$set": {
        "FollowupDate": b.get("FollowupDate"),
        "FollowupTime": b.get("FollowupTime") or "09:00",
        "Priority":     b.get("Priority", ""),
        "FollowupText": b.get("FollowupText", ""),
    }})
    return ok()

@app.put("/api/followups/{fid}/snooze")
async def snooze_followup(fid: int, request: Request):
    """Pushes SnoozedUntil forward by the requested number of minutes from
    now, so the reminder popup won't re-trigger for this item until that
    time passes - checked client-side alongside FollowupDate/Time."""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    minutes = int(b.get("minutes") or 10)
    snoozed_until = (datetime.now() + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%S")
    col("followups").update_one({"Id": fid}, {"$set": {"SnoozedUntil": snoozed_until}})
    return ok({"SnoozedUntil": snoozed_until})

@app.delete("/api/followups/{fid}")
async def delete_followup(fid: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("followups").delete_one({"Id": fid})
    return ok()

# ─────────────────────────────────────────────
#  CLIENTS
# ─────────────────────────────────────────────
@app.get("/api/clients")
async def get_clients():
    # Clients list is a shared lookup — always return all (used for sales dropdown autocomplete)
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    rows = list(shared_col("rio_clients").find({}, {"_id": 0, "ClientName": 1}).sort("ClientName", ASCENDING))
    return JSONResponse(content=[r["ClientName"] for r in rows if r.get("ClientName")])

@app.get("/api/rio_clients")
async def get_rio_clients(q: Optional[str] = Query(None)):
    """Alias for /api/billing/customers — used by customer autocomplete."""
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    query = {}
    if q: query["Name"] = {"$regex": q, "$options": "i"}
    rows = list(shared_col("rio_clients").find(query, {"_id": 0}).sort("ClientName", ASCENDING))
    # Rename ClientName → Name for billing compatibility
    result = [{"Id": r.get("Id"), "Name": r.get("ClientName", r.get("Name", "")),
               "Mobile": r.get("Mobile",""), "GSTNo": r.get("GSTNo",""),
               "State": r.get("State",""), "StateCode": r.get("StateCode",""),
               "Type": r.get("Type","")} for r in rows]
    return JSONResponse(content=result)


@app.post("/api/clients")
async def post_clients(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    name = (b.get("ClientName") or "").strip()
    created_by = (b.get("createdBy") or "").strip()
    if name:
        _canonical_client(name, created_by)
    return ok()

# ─────────────────────────────────────────────
#  CATEGORIES
# ─────────────────────────────────────────────
@app.delete("/api/clients/{client_name:path}")
async def delete_client(client_name: str):
    """Delete a client from the sales tracker clientsList."""
    if not await ensure_db(): return JSONResponse(content={"error":"DB offline"}, status_code=503)
    name = client_name.strip()
    shared_col("rio_clients").delete_one({"ClientName": {"$regex": f"^{re.escape(name)}$", "$options": "i"}})
    return ok({"success": True, "deleted": name})


@app.get("/api/categories")
async def get_categories():
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    rows = list(col("expense_categories").distinct("CategoryName"))
    return JSONResponse(content=sorted(rows))

@app.get("/api/expense_categories")
async def get_expense_categories_alias():
    """Alias for /api/categories — used by mobile/expense dropdown."""
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    rows = list(col("expense_categories").find({}, {"_id": 0}).sort(
        [("CategoryName", ASCENDING), ("SubCategoryName", ASCENDING)]))
    return JSONResponse(content=rows)


@app.get("/api/categories/all")
async def get_categories_all():
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    rows = list(col("expense_categories").find({}, {"_id": 0}).sort([("CategoryName", ASCENDING), ("SubCategoryName", ASCENDING)]))
    from collections import defaultdict
    mp = defaultdict(list)
    for r in rows:
        mp[r["CategoryName"]].append(r["SubCategoryName"])
    return JSONResponse(content=[{"category": k, "subcats": v} for k, v in mp.items()])

@app.get("/api/categories/subcats")
async def get_subcats(cat: str = Query("")):
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    rows = list(col("expense_categories").find({"CategoryName": cat}, {"_id": 0, "SubCategoryName": 1}).sort("SubCategoryName", ASCENDING))
    subs = [r["SubCategoryName"] for r in rows]
    return JSONResponse(content=subs if subs else ["Other"])

@app.post("/api/categories")
async def post_category(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    cn = (b.get("CategoryName") or "").strip()
    sn = (b.get("SubCategoryName") or "").strip()
    if cn and sn:
        exists = col("expense_categories").find_one({"CategoryName": cn, "SubCategoryName": sn})
        if not exists:
            new_id = next_id("expense_categories")
            col("expense_categories").insert_one({"Id": new_id, "CategoryName": cn, "SubCategoryName": sn})
    return ok()

@app.post("/api/categories/sync")
async def sync_categories(request: Request):
    rows = await request.json()
    inserted = 0
    for row in (rows if isinstance(rows, list) else []):
        cn = (row.get("CategoryName") or "").strip()
        sn = (row.get("SubCategoryName") or "").strip()
        if cn and sn:
            exists = col("expense_categories").find_one({"CategoryName": cn, "SubCategoryName": sn})
            if not exists:
                new_id = next_id("expense_categories")
                col("expense_categories").insert_one({"Id": new_id, "CategoryName": cn, "SubCategoryName": sn})
                inserted += 1
    return ok({"ok": True, "inserted": inserted})

# NOTE: must stay ABOVE /categories/{cat_id}, or 'byname' is read as a category id (HTTP 422) and Manage Categories deletes fail.
@app.delete("/api/categories/byname")
@app.delete("/api/billing/categories/byname")
async def delete_category_byname(category: str = Query(""), subcategory: str = Query("")):
    """Delete a category or subcategory by name."""
    if not await ensure_db(): return err("Database not connected", 503)
    try:
        if subcategory:
            # Delete specific subcategory
            col("expense_categories").delete_many({"CategoryName": category, "SubCategoryName": subcategory})
        elif category:
            # Check if any expenses use this category
            count = col("daily_expenses").count_documents({"Category": category})
            if count > 0:
                return err(f"Cannot delete: {count} expense records use this category", 400)
            col("expense_categories").delete_many({"CategoryName": category})
        return ok({"success": True})
    except Exception as e:
        return err(str(e), 500)

@app.delete("/api/categories/{cat_id}")
async def delete_category(cat_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("expense_categories").delete_one({"Id": cat_id})
    return ok()

# ─────────────────────────────────────────────
#  JOBS
# ─────────────────────────────────────────────
@app.get("/api/jobs")
async def get_jobs(fr: Optional[str] = Query(None, alias="from"), to: Optional[str] = Query(None)):
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    query = {}
    if fr: query["ConfirmedDate"] = {"$gte": fr}
    if to: query.setdefault("ConfirmedDate", {})["$lte"] = to
    rows = list(col("jobs").find(query, {"_id": 0}).sort("Id", DESCENDING))
    return JSONResponse(content=rows)

@app.post("/api/jobs")
async def post_jobs(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    new_id = next_id("jobs")
    # Auto-generate JobNo if not provided: J001, J002, ...
    job_no = (b.get("JobNo") or "").strip()
    if not job_no:
        pipeline = [{"$group": {"_id": None, "max": {"$max": "$Id"}}}]
        res = list(col("jobs").aggregate(pipeline))
        max_id = to_int(res[0]["max"]) if res else 0
        job_no = f"J{(max_id + 1):03d}"
    col("jobs").insert_one({
        "Id":           new_id,
        "JobNo":        job_no,
        "Customer":     b.get("Customer", ""),
        "JobName":      b.get("JobName", ""),
        "ConfirmedDate":b.get("ConfirmedDate"),
        "ProductSize":  b.get("ProductSize", ""),
        "Qty":          to_int(b.get("Qty")),
        "Status":       b.get("Status", ""),
        "DispatchDate": b.get("DispatchDate"),
    })
    return ok({"ok": True, "id": new_id, "jobNo": job_no})

@app.get("/api/jobcards/{job_id}")
async def get_jobcard(job_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    d = col("job_cards").find_one({"JobId": job_id}, {"_id": 0})
    return ok({"ok": True, "card": (d or {}).get("Card")})

@app.put("/api/jobcards/{job_id}")
async def put_jobcard(job_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    card = b.get("card") if isinstance(b, dict) else None
    if not isinstance(card, dict): return err("card required", 400)
    col("job_cards").update_one({"JobId": job_id}, {"$set": {"JobId": job_id, "Card": card, "UpdatedAt": datetime.utcnow().isoformat()}}, upsert=True)
    return ok({"ok": True})

@app.put("/api/jobs/{job_id}")
async def put_jobs(job_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    update = {
        "Customer":     b.get("Customer", ""),
        "JobName":      b.get("JobName", ""),
        "ConfirmedDate":b.get("ConfirmedDate"),
        "ProductSize":  b.get("ProductSize", ""),
        "Qty":          to_int(b.get("Qty")),
        "Status":       b.get("Status", ""),
        "DispatchDate": b.get("DispatchDate"),
    }
    for _k in ("CompletedDate", "PrevStatus"):
        if _k in b:
            update[_k] = b.get(_k)
    # Only update JobNo if provided (don't overwrite existing)
    if b.get("JobNo"):
        update["JobNo"] = b.get("JobNo")
    col("jobs").update_one({"Id": job_id}, {"$set": update})
    return ok()

@app.delete("/api/jobs/{job_id}")
async def delete_jobs(job_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("jobs").delete_one({"Id": job_id})
    return ok()

# ─────────────────────────────────────────────
#  ACCOUNT BALANCES
# ─────────────────────────────────────────────
@app.get("/api/accountbalances")
async def get_acct_balances():
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    rows = list(col("account_balances").find({}, {"_id": 0}).sort([("EntryDate", DESCENDING), ("Id", DESCENDING)]))
    return JSONResponse(content=rows)

@app.post("/api/accountbalances")
async def post_acct_balance(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    new_id = next_id("account_balances")
    col("account_balances").insert_one({
        "Id":          new_id,
        "AccountName": b.get("AccountName", ""),
        "EntryDate":   b.get("EntryDate"),
        "Balance":     to_float(b.get("Balance"), 0.0),
        "Notes":       b.get("Notes", ""),
    })
    return ok({"ok": True, "id": new_id})

@app.delete("/api/accountbalances/{ab_id}")
async def delete_acct_balance(ab_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("account_balances").delete_one({"Id": ab_id})
    return ok()

# ─────────────────────────────────────────────
#  LEDGER
# ─────────────────────────────────────────────
# ─────────────────────────────────────────────
#  BANK LOANS — outstanding, interest %, EMI payments
#  A loan holds principal + interest rate. Each EMI payment is split into principal
#  and interest: principal reduces the outstanding; interest is posted as an expense
#  (so Profit/Loss sees it); both debit the paying account in the ledger.
#  Same trust model as the other admin screens: gated to admin in the UI.
# ─────────────────────────────────────────────
def _num(v) -> float:
    """Number or 0.0 - the shared to_float() returns None for missing values when no default is given."""
    r = to_float(v, 0.0)
    return 0.0 if r is None else r

LOAN_ACCOUNTS = {"KVB MOM": "KVB MOM", "KVB Mani": "KVB Mani", "Indian Bank": "Indian Bank", "Cash": "Cash Balance"}

def _sync_loan_credit(loan_id: int, lender: str, principal: float, start: str, credit_key: str):
    """Post (or move / remove) the loan amount as a CREDIT in the chosen account's ledger on the loan start date."""
    old = list(col("account_ledger").find({"LoanCreditRef": loan_id}, {"_id": 0}))
    touched = {(o.get("AccountName"), o.get("FY")) for o in old}
    col("account_ledger").delete_many({"LoanCreditRef": loan_id})
    if credit_key:
        acct = LOAN_ACCOUNTS[credit_key]; fy = fy_from_date(start)
        col("account_ledger").insert_one({
            "Id": next_id("account_ledger"), "AccountName": acct, "EntryDate": start,
            "Description": f"Loan received — {lender}",
            "CreditAmt": round(principal, 2), "DebitAmt": 0, "Balance": 0, "EntryType": "Loan Received", "FY": fy,
            "ExpenseRef": None, "SalesRef": None, "LoanCreditRef": loan_id})
        touched.add((acct, fy))
        col("bank_loans").update_one({"Id": loan_id}, {"$set": {"CreditPosted": True}})
    for acct, fy in touched:
        if acct and fy: recalc_ledger_balances(acct, fy)
    return {"account": LOAN_ACCOUNTS[credit_key], "date": start, "fy": fy_from_date(start), "amount": round(principal, 2)} if credit_key else None

def _loan_view(loan: dict, payments: list) -> dict:
    principal = _num(loan.get("Principal"))
    p_paid = round(sum(_num(p.get("Principal")) for p in payments), 2)
    i_paid = round(sum(_num(p.get("Interest")) for p in payments), 2)
    pays = sorted(payments, key=lambda p: (p.get("Date", ""), p.get("Id", 0)), reverse=True)
    months = int(_num(loan.get("Months")))
    emi_paid = len(payments)
    return {**loan, "Payments": pays, "PrincipalPaid": p_paid, "InterestPaid": i_paid,
            "Outstanding": max(0.0, round(principal - p_paid, 2)),
            "Months": months, "EmiPaid": emi_paid, "EmiLeft": max(0, months - emi_paid) if months else None}

@app.get("/api/billing/loans")
async def billing_get_loans(request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    loans = list(col("bank_loans").find({}, {"_id": 0}).sort("Id", ASCENDING))
    # self-heal: a loan that names a credited account but has no ledger entry yet (e.g. it was saved by an older server) is posted now
    for l in loans:
        try:
            ck = (l.get("CreditAccount") or "").strip(); st = (l.get("StartDate") or "").strip()[:10]
            if ck in LOAN_ACCOUNTS and st and l.get("Id") and not l.get("CreditPosted") and not col("account_ledger").find_one({"LoanCreditRef": l["Id"]}, {"_id": 1}):
                _sync_loan_credit(int(l["Id"]), l.get("Lender", ""), _num(l.get("Principal")), st, ck)
        except Exception as e:
            logger.warning(f"loan ledger self-heal failed: {e}")
    by_loan = {}
    for p in col("loan_payments").find({}, {"_id": 0}):
        by_loan.setdefault(p.get("LoanId"), []).append(p)
    return JSONResponse(content=[_loan_view(l, by_loan.get(l.get("Id"), [])) for l in loans])

@app.post("/api/billing/loans")
async def billing_save_loan(request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    lender = (b.get("Lender") or "").strip()
    if not lender: return err("Lender is required")
    principal = _num(b.get("Principal"))
    if principal <= 0: return err("Loan amount must be greater than 0")
    rate = _num(b.get("Rate"))
    if rate < 0 or rate > 100: return err("Interest % must be between 0 and 100")
    emi = _num(b.get("EMI"))
    if emi < 0: return err("EMI cannot be negative")
    months = int(_num(b.get("Months")))
    if months < 0 or months > 600: return err("Total EMI months must be between 0 and 600")
    start = (b.get("StartDate") or "").strip()[:10]
    if start and not fy_from_date(start): return err("Invalid start date")
    acct = (b.get("Account") or "").strip()
    if acct and acct not in LOAN_ACCOUNTS: return err("Invalid paying account")
    credit_key = (b.get("CreditAccount") or "").strip()
    if credit_key and credit_key not in LOAN_ACCOUNTS: return err("Invalid credited account")
    if credit_key and not start: return err("Set the loan start date to post the credited amount in the ledger")
    fields = {"Lender": lender, "Name": (b.get("Name") or "").strip(), "Principal": round(principal, 2),
              "Rate": rate, "EMI": round(emi, 2), "Months": months, "StartDate": start, "Account": acct or "Indian Bank", "CreditAccount": credit_key,
              "Status": "closed" if (b.get("Status") == "closed") else "active"}
    today = datetime.utcnow().strftime("%Y-%m-%d")
    loan_id = b.get("Id")
    if loan_id:
        loan_id = int(loan_id)
        existing = col("bank_loans").find_one({"Id": loan_id}, {"_id": 0})
        if not existing: return err("Loan not found", 404)
        paid = sum(_num(p.get("Principal")) for p in col("loan_payments").find({"LoanId": loan_id}, {"_id": 0}))
        if principal + 0.005 < paid:
            return err(f"Loan amount cannot be less than the principal already repaid (Rs.{paid:,.2f})")
        hist = list(existing.get("RateHistory") or [])
        if abs(_num(existing.get("Rate")) - rate) > 1e-9:
            hist.append({"from": (b.get("RateFrom") or "").strip()[:10] or today, "rate": rate})
        fields["RateHistory"] = hist
        col("bank_loans").update_one({"Id": loan_id}, {"$set": fields})
        posted = _sync_loan_credit(loan_id, lender, principal, start, credit_key)
        return ok({"success": True, "id": loan_id, "ledger": posted})
    new_id = next_id("bank_loans")
    fields.update({"Id": new_id, "RateHistory": [{"from": start or today, "rate": rate}], "createdAt": datetime.utcnow().isoformat()})
    col("bank_loans").insert_one(fields)
    posted = _sync_loan_credit(new_id, lender, principal, start, credit_key)
    return ok({"success": True, "id": new_id, "ledger": posted})

@app.delete("/api/billing/loans/{loan_id}")
async def billing_delete_loan(loan_id: int, request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    if col("loan_payments").count_documents({"LoanId": loan_id}) > 0:
        return err("This loan has EMI payments recorded. Delete those payments first (or mark the loan Closed instead).", 400)
    r = col("bank_loans").delete_one({"Id": loan_id})
    if r.deleted_count == 0: return err("Loan not found", 404)
    _sync_loan_credit(loan_id, "", 0, "", "")
    return ok({"success": True})

@app.post("/api/billing/loans/{loan_id}/payment")
async def billing_loan_payment(loan_id: int, request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    loan = col("bank_loans").find_one({"Id": loan_id}, {"_id": 0})
    if not loan: return err("Loan not found", 404)
    b = await request.json()
    dt = (b.get("Date") or "").strip()[:10]
    fy = fy_from_date(dt) if dt else ""
    if not fy: return err("A valid payment date is required")
    pm = (b.get("Account") or "").strip()
    acct = LOAN_ACCOUNTS.get(pm)
    if not acct: return err("Choose the account the EMI was paid from")
    principal = round(_num(b.get("Principal")), 2)
    interest  = round(_num(b.get("Interest")), 2)
    if principal < 0 or interest < 0: return err("Amounts cannot be negative")
    if principal + interest <= 0: return err("Enter the principal and/or interest paid")
    paid_before = sum(_num(p.get("Principal")) for p in col("loan_payments").find({"LoanId": loan_id}, {"_id": 0}))
    outstanding = round(_num(loan.get("Principal")) - paid_before, 2)
    if principal > outstanding + 0.005:
        return err(f"Principal Rs.{principal:,.2f} is more than the outstanding Rs.{outstanding:,.2f}")
    note = (b.get("Note") or "").strip()
    lender = loan.get("Lender", "Loan")
    pay_id = next_id("loan_payments")
    exp_id = None
    if interest > 0:
        exp_id = next_id("daily_expenses")
        col("daily_expenses").insert_one({
            "Id": exp_id, "createdBy": "loan", "ExpDate": dt, "Category": "Admin & Finance",
            "SubCategory": "Bank Interest", "PaymentMode": pm,
            "Description": f"Loan interest — {lender}" + (f" ({note})" if note else ""),
            "Amount": interest, "LoanPayRef": pay_id})
        col("account_ledger").insert_one({
            "Id": next_id("account_ledger"), "AccountName": acct, "EntryDate": dt,
            "Description": f"Expense: Bank Interest — Loan interest — {lender}",
            "CreditAmt": 0, "DebitAmt": interest, "Balance": 0, "EntryType": "Expense", "FY": fy,
            "ExpenseRef": exp_id, "SalesRef": None, "LoanPayRef": pay_id})
    if principal > 0:
        col("account_ledger").insert_one({
            "Id": next_id("account_ledger"), "AccountName": acct, "EntryDate": dt,
            "Description": f"Loan repayment (principal) — {lender}",
            "CreditAmt": 0, "DebitAmt": principal, "Balance": 0, "EntryType": "Loan Repayment", "FY": fy,
            "ExpenseRef": None, "SalesRef": None, "LoanPayRef": pay_id})
    recalc_ledger_balances(acct, fy)
    col("loan_payments").insert_one({
        "Id": pay_id, "LoanId": loan_id, "Date": dt, "Account": pm, "Principal": principal, "Interest": interest,
        "Total": round(principal + interest, 2), "Note": note, "ExpenseId": exp_id, "FY": fy,
        "createdAt": datetime.utcnow().isoformat()})
    left = round(outstanding - principal, 2)
    if b.get("CloseLoan"):
        col("bank_loans").update_one({"Id": loan_id}, {"$set": {"Status": "closed", "ClosedDate": dt, "ClosedShort": max(0.0, left)}})
    return ok({"success": True, "id": pay_id, "outstanding": left, "closed": bool(b.get("CloseLoan"))})

@app.delete("/api/billing/loan-payments/{pay_id}")
async def billing_delete_loan_payment(pay_id: int, request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    p = col("loan_payments").find_one({"Id": pay_id}, {"_id": 0})
    if not p: return err("Payment not found", 404)
    col("account_ledger").delete_many({"LoanPayRef": pay_id})
    if p.get("ExpenseId"):
        col("daily_expenses").delete_one({"Id": p["ExpenseId"]})
    col("loan_payments").delete_one({"Id": pay_id})
    acct = LOAN_ACCOUNTS.get(p.get("Account", ""))
    fy = p.get("FY") or fy_from_date(p.get("Date", ""))
    if acct and fy: recalc_ledger_balances(acct, fy)
    return ok({"success": True})

@app.get("/api/ledger/debug")
async def ledger_debug():
    total = col("account_ledger").count_documents({})
    rows = list(col("account_ledger").find({}, {"_id": 0}).sort("Id", DESCENDING).limit(20))
    return JSONResponse(content={"total": total, "rows": rows})

@app.get("/api/ledger/prev-closing")
async def ledger_prev_closing(fy: str = Query("")):
    if not fy:
        return JSONResponse(content=[])
    fy_year = int(fy.split("-")[0])
    prev_fy = f"{fy_year-1}-{str(fy_year)[-2:]}"
    result = []
    for acct in ["KVB MOM", "KVB Mani", "Indian Bank", "Cash Balance"]:
        last = col("account_ledger").find_one(
            {"AccountName": acct, "FY": prev_fy},
            sort=[("EntryDate", DESCENDING), ("Id", DESCENDING)]
        )
        bal = to_float(last["Balance"]) if last else 0.0
        result.append({"AccountName": acct, "ClosingBalance": bal})
    return JSONResponse(content=result)

@app.get("/api/ledger/opening")
async def get_ledger_opening(fy: str = Query("")):
    if not fy:
        return JSONResponse(content=[])
    rows = list(col("account_opening_balances").find({"FY": fy}, {"_id": 0}))
    return JSONResponse(content=rows)

@app.post("/api/ledger/opening")
async def post_ledger_opening(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    fy = (b.get("FY") or "").strip()
    if not fy:
        return err("FY required")
    for acct in ["KVB MOM", "KVB Mani", "Indian Bank", "Cash Balance"]:
        val = to_float(b.get(acct), 0.0)
        exists = col("account_opening_balances").find_one({"AccountName": acct, "FY": fy})
        if exists:
            col("account_opening_balances").update_one(
                {"AccountName": acct, "FY": fy},
                {"$set": {"OpeningBal": val}}
            )
        else:
            col("account_opening_balances").insert_one({"AccountName": acct, "FY": fy, "OpeningBal": val})
    return ok()

@app.delete("/api/ledger/clear-opening")
async def clear_ledger_opening(fy: str = Query("")):
    if not await ensure_db(): return err("Database not connected", 503)
    if not fy:
        return ok({"ok": False})
    col("account_ledger").delete_many({"EntryType": "Opening", "FY": fy})
    col("account_opening_balances").delete_many({"FY": fy})
    return ok()

@app.get("/api/ledger")
async def get_ledger(
    account: Optional[str] = Query(None),
    fy: Optional[str] = Query(None),
    month: Optional[str] = Query(None)
):
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    if not fy:
        return JSONResponse(content=[])
    query = {"FY": fy}
    if account: query["AccountName"] = account
    if month:   query["EntryDate"] = {"$regex": f"^{month}"}
    rows = list(col("account_ledger").find(query, {"_id": 0}).sort([("EntryDate", ASCENDING), ("Id", ASCENDING)]))
    return JSONResponse(content=rows)

@app.post("/api/ledger")
async def post_ledger(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    acct  = (b.get("AccountName") or "").strip()
    dt    = (b.get("EntryDate") or "").strip() or datetime.now().strftime("%Y-%m-%d")
    desc  = (b.get("Description") or "").strip()
    cr    = to_float(b.get("CreditAmt"), 0.0)
    dr    = to_float(b.get("DebitAmt"), 0.0)
    etype = (b.get("EntryType") or "Manual").strip()
    fy    = (b.get("FY") or "").strip()
    if not acct: return err("AccountName required")
    if not fy:   return err("FY required")
    if cr > 0 and dr > 0:
        return err("A ledger entry can only be a Credit or a Debit, not both — please enter one amount and leave the other at 0")
    if etype == "Opening":
        new_bal = cr - dr
    else:
        last = col("account_ledger").find_one(
            {"AccountName": acct, "FY": fy},
            sort=[("EntryDate", DESCENDING), ("Id", DESCENDING)]
        )
        if last:
            prev = to_float(last["Balance"], 0.0)
        else:
            ob = col("account_opening_balances").find_one({"AccountName": acct, "FY": fy})
            prev = to_float(ob["OpeningBal"]) if ob else 0.0
        new_bal = prev + cr - dr
    new_id = next_id("account_ledger")
    col("account_ledger").insert_one({
        "Id": new_id, "AccountName": acct, "EntryDate": dt,
        "Description": desc, "CreditAmt": cr, "DebitAmt": dr,
        "Balance": new_bal, "EntryType": etype, "FY": fy,
        "ExpenseRef": None, "SalesRef": None
    })
    return ok({"ok": True, "balance": new_bal})

@app.delete("/api/ledger/reset")
async def ledger_reset():
    if not await ensure_db(): return err("Database not connected", 503)
    col("account_ledger").delete_many({})
    col("account_opening_balances").delete_many({})
    return ok()

@app.delete("/api/ledger/{led_id}")
async def delete_ledger_entry(led_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("account_ledger").delete_one({"Id": led_id})
    return ok()

@app.post("/api/ledger/migrate")
async def ledger_migrate(request: Request):
    b = await request.json()
    fy = (b.get("FY") or "").strip()
    if not fy: return err("FY required")
    fy_from, fy_to = fy_range(fy)
    exp_count = sales_count = skip_count = 0

    # Import expenses
    exp_rows = list(col("daily_expenses").find(
        {"ExpDate": {"$gte": fy_from, "$lte": fy_to}},
        {"_id": 0}
    ).sort([("ExpDate", ASCENDING), ("Id", ASCENDING)]))

    for row in exp_rows:
        exp_id = to_int(row.get("Id"))
        already = col("account_ledger").count_documents({"ExpenseRef": exp_id})
        if already > 0: skip_count += 1; continue
        pm = (row.get("PaymentMode") or "").strip()
        acct_map = {"KVB MOM":"KVB MOM","KVB Mani":"KVB Mani","Indian Bank":"Indian Bank","Cash":"Cash Balance"}
        acct = acct_map.get(pm)
        if not acct: skip_count += 1; continue
        exp_date = row.get("ExpDate", "")
        amt = to_float(row.get("Amount"), 0.0)
        sub_cat = (row.get("SubCategory") or "").strip()
        desc_str = (row.get("Description") or "").strip()
        desc = f"Expense: {sub_cat} — {desc_str}" if desc_str else f"Expense: {sub_cat}"
        last = col("account_ledger").find_one({"AccountName": acct, "FY": fy}, sort=[("EntryDate", DESCENDING), ("Id", DESCENDING)])
        prev = to_float(last["Balance"]) if last else 0.0
        new_bal = prev - amt
        led_id = next_id("account_ledger")
        col("account_ledger").insert_one({
            "Id": led_id, "AccountName": acct, "EntryDate": exp_date,
            "Description": desc, "CreditAmt": 0, "DebitAmt": amt,
            "Balance": new_bal, "EntryType": "Expense", "FY": fy,
            "ExpenseRef": exp_id, "SalesRef": None
        })
        exp_count += 1

    # Import sales payments
    sales_rows = list(col("sales_records").find(
        {"OrderDate": {"$gte": fy_from, "$lte": fy_to}},
        {"_id": 0}
    ).sort([("OrderDate", ASCENDING), ("SNo", ASCENDING)]))

    acct_map = {"KVB MOM":"KVB MOM","KVB Mani":"KVB Mani","Indian Bank":"Indian Bank","Cash":"Cash Balance"}
    for row in sales_rows:
        sno = to_int(row.get("SNo"))
        already = col("account_ledger").count_documents({"SalesRef": sno})
        if already > 0: skip_count += 1; continue
        cust = (row.get("Customer") or "").strip()
        job  = (row.get("JobName") or "").strip()
        jn_str = f" — {job}" if job else ""
        desc = f"Sales: {cust}{jn_str}"
        payments = [
            {"Amt": row.get("AdvanceAmt"),        "Date": row.get("AdvanceDate"),  "Mode": row.get("AdvanceMode","")},
            {"Amt": row.get("BalanceSettledAmt"), "Date": row.get("BalanceDate"),  "Mode": row.get("BalanceMode","")},
            {"Amt": row.get("Balance2Amt"),       "Date": row.get("Balance2Date"), "Mode": row.get("Balance2Mode","")},
            {"Amt": row.get("Balance3Amt"),       "Date": row.get("Balance3Date"), "Mode": row.get("Balance3Mode","")},
            {"Amt": row.get("Balance4Amt"),       "Date": row.get("Balance4Date"), "Mode": row.get("Balance4Mode","")},
        ]
        added = False
        for pay in payments:
            amt  = to_float(pay["Amt"])
            pdate = (pay["Date"] or "").strip()
            mode = (pay["Mode"] or "").strip()
            if not amt or amt <= 0 or not pdate: continue
            acct = acct_map.get(mode)
            if not acct: continue
            last = col("account_ledger").find_one({"AccountName": acct, "FY": fy}, sort=[("EntryDate", DESCENDING), ("Id", DESCENDING)])
            prev = to_float(last["Balance"]) if last else 0.0
            new_bal = prev + amt
            led_id = next_id("account_ledger")
            col("account_ledger").insert_one({
                "Id": led_id, "AccountName": acct, "EntryDate": pdate,
                "Description": desc, "CreditAmt": amt, "DebitAmt": 0,
                "Balance": new_bal, "EntryType": "Credit", "FY": fy,
                "ExpenseRef": None, "SalesRef": sno
            })
            added = True
            sales_count += 1
        if not added: skip_count += 1

    return ok({"ok": True, "expenseEntries": exp_count, "salesEntries": sales_count, "skipped": skip_count})

# ─────────────────────────────────────────────
#  BILLING — CUSTOMERS
# ─────────────────────────────────────────────
@app.get("/api/billing/status")
async def billing_status():
    cc = shared_col("rio_clients").count_documents({})
    pc = col("products").count_documents({})
    ic = col("sales_invoices").count_documents({"Status": {"$ne": "Cancelled"}})
    return JSONResponse(content={"ready": True, "server": "MongoDB Atlas", "database": MONGO_DB, "version": "3.0", "customers": cc, "products": pc, "invoices": ic})

@app.get("/api/billing/customers")
async def billing_get_customers(q: Optional[str] = Query(None), scope: Optional[str] = Query(None), user: Optional[str] = Query(None)):
    if q:
        query = {"$or": [
            {"ClientName": {"$regex": q, "$options": "i"}},
            {"Mobile": {"$regex": q, "$options": "i"}},
            {"GSTNo": {"$regex": q, "$options": "i"}},
        ]}
    else:
        query = {}
    # Customers are shared data — do NOT filter by createdBy/scope.
    # Scope (own/all) applies only to transactional data (sales, invoices, quotations).
    rows = list(shared_col("rio_clients").find(query, {"_id": 0}).sort("ClientName", ASCENDING))
    # Rename ClientName → Name for billing compatibility
    result = []
    for r in rows:
        result.append({
            "Id": r.get("Id"), "Name": r.get("ClientName",""),
            "BillToAddress": r.get("BillToAddress",""), "ShipToAddress": r.get("ShipToAddress",""),
            "State": r.get("State",""), "StateCode": r.get("StateCode",""),
            "Mobile": r.get("Mobile",""), "GSTNo": r.get("GSTNo",""),
            "Email": r.get("Email",""), "CustomerType": r.get("CustomerType",""),
        })
    return JSONResponse(content=result)

@app.post("/api/billing/customers")
async def billing_post_customer(request: Request):
    b = await request.json()
    name = (b.get("Name") or "").strip()
    if not name: return err("Name required")
    existing = shared_col("rio_clients").find_one({"ClientName": {"$regex": f"^{re.escape(name)}$", "$options": "i"}})
    update_doc = {
        "BillToAddress": b.get("BillToAddress",""), "ShipToAddress": b.get("ShipToAddress",""),
        "State": b.get("State",""), "StateCode": b.get("StateCode",""),
        "Mobile": b.get("Mobile",""), "GSTNo": b.get("GSTNo",""),
        "Email": b.get("Email",""), "CustomerType": b.get("CustomerType",""),
    }
    if existing:
        shared_col("rio_clients").update_one({"Id": existing["Id"]}, {"$set": update_doc})
        return ok({"success": True, "id": existing["Id"]})
    else:
        new_id = next_id("rio_clients")
        created_by = (b.get("createdBy") or "").strip()
        shared_col("rio_clients").insert_one({"Id": new_id, "ClientName": name, "createdBy": created_by, **update_doc})
        return ok({"success": True, "id": new_id})

@app.get("/api/billing/customers/byname")
async def billing_customer_byname(name: str = Query("")):
    if not name: return err("name required")
    r = shared_col("rio_clients").find_one({"ClientName": name}, {"_id": 0})
    if not r:
        r = shared_col("rio_clients").find_one({"ClientName": {"$regex": name, "$options": "i"}}, {"_id": 0})
    if not r: return err("Not found", 404)
    return JSONResponse(content={"Id": r.get("Id"), "Name": r.get("ClientName",""), **{k: r.get(k,"") for k in ["BillToAddress","ShipToAddress","State","StateCode","Mobile","GSTNo","Email","CustomerType"]}})

def _filled(v):
    return v is not None and bool(str(v).strip())

_CUST_DETAIL_FIELDS = ("BillToAddress", "ShipToAddress", "State", "StateCode", "Mobile", "GSTNo", "Email", "CustomerType")

def _cust_completeness(r):
    """Which duplicate to keep: the one with a GST number first, then a billing address, then the one with the
    most of the other details (shipping address, mobile, email, state, state code, type) filled in."""
    others = sum(1 for k in ("ShipToAddress", "Mobile", "Email", "State", "StateCode", "CustomerType") if _filled(r.get(k)))
    return (_filled(r.get("GSTNo")), _filled(r.get("BillToAddress")), others)

# NOTE: these two fixed-path routes must stay ABOVE the /{cust_id} routes - otherwise the server reads the word
# 'duplicates' as a customer id and answers HTTP 422.
@app.get("/api/billing/customers/duplicates")
async def billing_find_duplicate_customers():
    """Group existing customers by a normalized (trimmed, lowercased) name
    and return only the groups with more than one record - i.e. actual
    duplicates already sitting in the data, regardless of how they got
    there (case differences, pre-fix renames, etc.)."""
    if not await ensure_db(): return err("Database not connected", 503)
    all_custs = list(shared_col("rio_clients").find({}, {"_id": 0}))
    groups = {}
    for c in all_custs:
        name = (c.get("ClientName") or c.get("Name") or "").strip()
        if not name: continue
        groups.setdefault(name.lower(), []).append(c)
    dup_groups = []
    for recs in groups.values():
        if len(recs) < 2: continue
        # most complete record first (GST, then address, then the rest); on a tie the older record (lower Id) first
        recs.sort(key=lambda r: (_cust_completeness(r), -(r.get("Id") or 0)), reverse=True)
        dup_groups.append([{
            "Id": r.get("Id"), "Name": (r.get("ClientName") or r.get("Name") or "").strip(),
            "Mobile": r.get("Mobile", ""), "GSTNo": r.get("GSTNo", ""), "State": r.get("State", ""),
            "BillToAddress": r.get("BillToAddress", ""), "ShipToAddress": r.get("ShipToAddress", ""),
            "Email": r.get("Email", ""), "StateCode": r.get("StateCode", ""), "CustomerType": r.get("CustomerType", ""),
            "createdBy": r.get("createdBy", ""),
        } for r in recs])
    return JSONResponse(content={"groups": dup_groups, "count": len(dup_groups)})

@app.post("/api/billing/customers/merge-duplicates")
async def billing_merge_duplicate_customers(request: Request):
    """Merge one or more duplicate customer records into a single
    'keep' record: rewrites historical sales/invoices/quotations that
    used any of the removed records' names over to the kept record's
    current name, then deletes the removed records."""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    keep_id = b.get("keepId")
    remove_ids = b.get("removeIds") or []
    if not keep_id or not remove_ids:
        return err("keepId and removeIds are required")
    keep = shared_col("rio_clients").find_one({"Id": keep_id}, {"_id": 0})
    if not keep:
        return err("Keep-customer not found", 404)
    current_name = (keep.get("ClientName") or keep.get("Name") or "").strip()
    if not current_name:
        return err("Kept customer has no name on record", 400)

    # Before anything is deleted, copy any detail the kept record is missing from the records being removed, so a GST
    # number / address / mobile held only by a duplicate is not lost. Where both have a value the kept record's wins.
    donors = []
    for rid in remove_ids:
        if rid == keep_id: continue
        d = shared_col("rio_clients").find_one({"Id": rid}, {"_id": 0})
        if d: donors.append(d)
    donors.sort(key=_cust_completeness, reverse=True)
    backfill = {}
    for k in _CUST_DETAIL_FIELDS:
        if not _filled(keep.get(k)):
            for d in donors:
                if _filled(d.get(k)):
                    backfill[k] = d[k]; break
    if backfill:
        shared_col("rio_clients").update_one({"Id": keep_id}, {"$set": backfill})
        keep.update(backfill)

    # What is written onto existing invoices / quotations: the name always, and a detail only when it HAS a value -
    # a blank never overwrites what an old invoice already says (e.g. its GST number).
    inv_update = {"CustomerName": current_name}
    for dst, src in (("CustomerGST", "GSTNo"), ("CustomerStateCode", "StateCode"), ("CustomerAddress", "BillToAddress"),
                     ("CustomerState", "State"), ("CustomerMobile", "Mobile"), ("CustomerEmail", "Email")):
        if _filled(keep.get(src)):
            inv_update[dst] = keep.get(src)
    sales_total = inv_total = quot_total = 0
    removed = []
    for rid in remove_ids:
        if rid == keep_id: continue
        rec = shared_col("rio_clients").find_one({"Id": rid}, {"_id": 0})
        if not rec: continue
        old_name = (rec.get("ClientName") or rec.get("Name") or "").strip()
        if old_name:
            name_regex = re.compile(f"^{re.escape(old_name)}$", re.IGNORECASE)
            sales_total += col("sales_records").update_many(
                {"Customer": name_regex}, {"$set": {"Customer": current_name}}
            ).modified_count
            inv_total += col("sales_invoices").update_many(
                {"$or": [{"CustomerId": rid}, {"CustomerName": name_regex}]}, {"$set": inv_update}
            ).modified_count
            quot_total += col("quotations").update_many(
                {"$or": [{"CustomerId": rid}, {"CustomerName": name_regex}]}, {"$set": inv_update}
            ).modified_count
        shared_col("rio_clients").delete_one({"Id": rid})
        removed.append(rid)

    return ok({"success": True, "removed": removed, "sales": sales_total, "invoices": inv_total, "quotations": quot_total, "carried": sorted(backfill)})

@app.get("/api/billing/customers/{cust_id}")
async def billing_get_customer(cust_id: int):
    r = shared_col("rio_clients").find_one({"Id": cust_id}, {"_id": 0})
    if not r: return err("Not found", 404)
    return JSONResponse(content={"Id": r.get("Id"), "Name": r.get("ClientName",""), **{k: r.get(k,"") for k in ["BillToAddress","ShipToAddress","State","StateCode","Mobile","GSTNo","Email","CustomerType"]}})

@app.put("/api/billing/customers/{cust_id}")
async def billing_put_customer(cust_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    name = (b.get("Name") or "").strip()
    if not name:
        return err("Customer name required")
    name_collision = shared_col("rio_clients").find_one(
        {"ClientName": {"$regex": f"^{re.escape(name)}$", "$options": "i"}, "Id": {"$ne": cust_id}},
        {"_id": 0, "Id": 1}
    )
    if name_collision:
        return err(f"Another customer already has the name \"{name}\" (Id {name_collision['Id']}). "
                    f"Use Check Duplicates to merge them instead of renaming into a collision.", 409)
    ship = (b.get("ShipToAddress") or "").strip() or (b.get("BillToAddress") or "").strip()
    existing = shared_col("rio_clients").find_one({"Id": cust_id}, {"_id": 0, "ClientName": 1, "Name": 1, "PreviousNames": 1}) or {}
    update_set = {
        "ClientName":    name,
        "Name":          name,
        "Address":       b.get("Address", b.get("BillToAddress", "")),
        "BillToAddress": b.get("BillToAddress", ""),
        "ShipToAddress": ship,
        "State":         b.get("State", ""),
        "StateCode":     b.get("StateCode", ""),
        "Mobile":        b.get("Mobile", ""),
        "GSTNo":         b.get("GSTNo", ""),
        "Email":         b.get("Email", ""),
        "CustomerType":  b.get("CustomerType", ""),
    }
    # If the name actually changed, remember the old name so "Update
    # Everywhere" can still find historical sales/invoices/quotations that
    # were saved under that old spelling, even after this rename.
    old_name = (existing.get("ClientName") or existing.get("Name") or "").strip()
    if old_name and old_name.lower() != name.lower():
        prev = existing.get("PreviousNames") or []
        if old_name not in prev:
            prev.append(old_name)
        update_set["PreviousNames"] = prev
    result = shared_col("rio_clients").update_one({"Id": cust_id}, {"$set": update_set})
    if result.matched_count == 0:
        return err("Customer not found", 404)
    return ok({"success": True})

@app.post("/api/customers/{cust_id}/update-everywhere")
@app.post("/api/billing/customers/{cust_id}/update-everywhere")
async def customer_update_everywhere(cust_id: int, request: Request):
    """
    Push this customer's CURRENT details (name, GST, state, mobile, email,
    address) onto every existing sales record, invoice and quotation that
    was saved under this customer's current name OR any of its previously
    known names (tracked automatically whenever the customer is renamed).
    This does not change any totals/amounts — only the customer-identifying
    text fields that were copied onto those records at the time they were
    created.

    Optional body: {"oldName": "..."} — manually add an old spelling to
    search for, useful if a rename happened before this tracking existed.
    """
    if not await ensure_db(): return err("Database not connected", 503)
    cust = shared_col("rio_clients").find_one({"Id": cust_id}, {"_id": 0})
    if not cust:
        return err("Customer not found", 404)

    try:
        body = await request.json()
    except Exception:
        body = {}
    manual_old_name = (body.get("oldName") or "").strip() if isinstance(body, dict) else ""

    current_name = (cust.get("ClientName") or cust.get("Name") or "").strip()
    if not current_name:
        return err("This customer has no name on record", 400)
    prev_names = cust.get("PreviousNames") or []
    all_names = list({current_name, *prev_names})
    if manual_old_name:
        all_names.append(manual_old_name)
        # Persist it for next time too, so this only needs to be done once.
        if manual_old_name not in prev_names:
            shared_col("rio_clients").update_one(
                {"Id": cust_id},
                {"$addToSet": {"PreviousNames": manual_old_name}}
            )

    name_regex = {"$in": [re.compile(f"^{re.escape(n)}$", re.IGNORECASE) for n in all_names]}

    # ── Sales records: only the plain Customer text field exists here ──
    sales_result = col("sales_records").update_many(
        {"Customer": name_regex},
        {"$set": {"Customer": current_name}}
    )

    # ── Invoices: name + GST + state code + address/mobile/email ──
    inv_update = {
        "CustomerName":       current_name,
        "CustomerGST":        cust.get("GSTNo", ""),
        "CustomerStateCode":  cust.get("StateCode", ""),
        "CustomerAddress":    cust.get("BillToAddress", ""),
        "CustomerState":      cust.get("State", ""),
        "CustomerMobile":     cust.get("Mobile", ""),
        "CustomerEmail":      cust.get("Email", ""),
    }
    inv_result = col("sales_invoices").update_many(
        {"$or": [{"CustomerId": cust_id}, {"CustomerName": name_regex}]},
        {"$set": inv_update}
    )

    # ── Quotations: same fields as invoices ──
    quot_result = col("quotations").update_many(
        {"$or": [{"CustomerId": cust_id}, {"CustomerName": name_regex}]},
        {"$set": inv_update}
    )

    return ok({
        "success": True,
        "sales": sales_result.modified_count,
        "invoices": inv_result.modified_count,
        "quotations": quot_result.modified_count,
    })

@app.delete("/api/billing/customers/{cust_id}")
async def billing_delete_customer(cust_id: int, user: Optional[str] = Query(None), scope: Optional[str] = Query(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    # IMPORTANT: find_one with an inclusion projection like {"createdBy": 1}
    # returns an EMPTY DICT {} (not None) when the document exists but has
    # no createdBy field — and {} is falsy in Python, so `if not record`
    # incorrectly treated "found, but no createdBy" the same as "not found".
    # Fix: check existence explicitly with `record is None`, and rely on
    # full deletion only after we've confirmed it actually exists.
    exists = shared_col("rio_clients").count_documents({"Id": cust_id}, limit=1) > 0
    if not exists:
        return err("Customer not found", 404)
    record = shared_col("rio_clients").find_one({"Id": cust_id}, {"_id": 0, "createdBy": 1}) or {}
    # Scope check: scoped users can only delete their own records
    if scope == "own" and user:
        record_owner = record.get("createdBy", "")
        if record_owner and record_owner != user:
            return err("Access denied — you can only delete customers you created.", 403)
    shared_col("rio_clients").delete_one({"Id": cust_id})
    return ok({"success": True})

# ─────────────────────────────────────────────
#  ADMIN — FULL DATABASE BACKUP / RESTORE
#  Covers both company databases (RioPrintMedia and RainbowUmbrellas),
#  every collection in each. Gated to admin-only in the UI; this endpoint
#  itself doesn't carry its own auth check, same trust model as the rest
#  of this backend's admin-ish endpoints - the button is simply never
#  shown to non-admins.
# ─────────────────────────────────────────────
@app.get("/api/admin/backup")
async def admin_backup_database(request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    if not _client: return err("No DB client")
    from bson import json_util
    result = {}
    warnings = []
    for db_name in [MONGO_DB, MONGO_DB_RAINBOW]:
        try:
            db = _client[db_name]
            db_dump = {}
            for coll_name in db.list_collection_names():
                try:
                    db_dump[coll_name] = list(db[coll_name].find({}, {"_id": 0}))
                except Exception as e:
                    warnings.append(f"{db_name}.{coll_name}: {e}")
            result[db_name] = db_dump
        except Exception as e:
            # One database being unreachable (permissions, doesn't exist on this
            # cluster tier, etc.) shouldn't sink the whole backup - record it and
            # keep going so the other database still gets backed up.
            warnings.append(f"{db_name}: {e}")
    payload = {
        "takenAt": datetime.utcnow().isoformat(),
        "databases": result,
        "warnings": warnings,
    }
    try:
        # json_util.dumps (not plain json.dumps/JSONResponse) is what actually
        # handles datetime, ObjectId, Decimal128 and other BSON types that real
        # Mongo documents commonly contain - a plain JSONResponse throws on the
        # first such field it hits anywhere in any collection, which is almost
        # certainly what the HTTP 500 was.
        body = json_util.dumps(payload)
        return Response(content=body, media_type="application/json")
    except Exception as e:
        return err(f"Backup built but could not be serialized: {e}", 500)

@app.post("/api/admin/restore")
async def admin_restore_database(request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    if not _client: return err("No DB client")
    from bson import json_util
    try:
        raw = await request.body()
        body = json_util.loads(raw)
    except Exception as e:
        return err(f"Could not parse backup file: {e}")
    databases = body.get("databases")
    if not isinstance(databases, dict) or not databases:
        return err("Backup file has no 'databases' section - is this a valid backup file?")
    try:
        summary = {}
        problems = []
        from pymongo.errors import BulkWriteError
        for db_name, collections in databases.items():
            if not isinstance(collections, dict): continue
            db = _client[db_name]
            db_summary = {}
            for coll_name, docs in collections.items():
                if not isinstance(docs, list): continue
                try:
                    clean = [{k: v for k, v in d.items() if k != "_id"} for d in docs if isinstance(d, dict)]
                    db[coll_name].delete_many({})
                    done = 0
                    for i in range(0, len(clean), 500):          # in pieces: one bad record can no longer blank a whole table
                        chunk = clean[i:i + 500]
                        try:
                            db[coll_name].insert_many(chunk, ordered=False)
                            done += len(chunk)
                        except BulkWriteError as e:
                            errs = (e.details or {}).get("writeErrors", [])
                            done += len(chunk) - len(errs)
                            for we in errs[:3]:
                                problems.append(f"{db_name}.{coll_name}: a record was skipped ({str(we.get('errmsg', ''))[:90]})")
                        except Exception as e:
                            problems.append(f"{db_name}.{coll_name}: {len(chunk)} record(s) failed ({str(e)[:90]})")
                    db_summary[coll_name] = done
                    if done != len(clean):
                        problems.append(f"{db_name}.{coll_name}: only {done} of {len(clean)} records restored")
                except Exception as e:
                    db_summary[coll_name] = 0
                    problems.append(f"{db_name}.{coll_name}: not restored ({str(e)[:120]})")
            summary[db_name] = db_summary
        if MONGO_DB in databases:
            reseed_counters()                  # the restored counters have no _id: rebuild them, or the next new entry could get a number that is already taken
        return ok({"success": True, "restored": summary, "problems": problems})
    except Exception as e:
        return err(str(e), 500)

# ─────────────────────────────────────────────
#  BILLING — PRODUCTS
# ─────────────────────────────────────────────
@app.get("/api/billing/products/nextcode")
async def billing_nextcode():
    return JSONResponse(content={"code": next_product_code()})

@app.get("/api/billing/products")
async def billing_get_products(q: Optional[str] = Query(None)):
    if q:
        query = {"$or": [{"Name": {"$regex": q, "$options": "i"}}, {"Code": {"$regex": q, "$options": "i"}}]}
    else:
        query = {}
    rows = list(col("products").find(query, {"_id": 0}).sort("Code", ASCENDING))
    return JSONResponse(content=rows)

@app.post("/api/billing/products")
async def billing_post_product(request: Request):
    b = await request.json()
    name = (b.get("Name") or "").strip()
    if not name: return err("Name required")
    code = (b.get("Code") or "").strip() or next_product_code()
    new_id = next_id("products")
    col("products").insert_one({
        "Id": new_id, "Code": code, "Name": name,
        "createdBy": (b.get("createdBy") or "").strip(),
        "PrintName": b.get("PrintName",""), "HSN": b.get("HSN",""),
        "Category": b.get("Category",""), "Unit": b.get("Unit","Nos"),
        "GSTRate": to_float(b.get("GSTRate"), 18.0),
    })
    return ok({"success": True, "id": new_id, "code": code})

@app.get("/api/billing/products/{prod_id}")
async def billing_get_product(prod_id: int):
    r = col("products").find_one({"Id": prod_id}, {"_id": 0})
    if not r: return err("Not found", 404)
    return JSONResponse(content=r)

@app.put("/api/billing/products/{prod_id}")
async def billing_put_product(prod_id: int, request: Request):
    b = await request.json()
    col("products").update_one({"Id": prod_id}, {"$set": {
        "Code": b.get("Code",""), "Name": b.get("Name",""),
        "PrintName": b.get("PrintName",""), "HSN": b.get("HSN",""),
        "Category": b.get("Category",""), "Unit": b.get("Unit","Nos"),
        "GSTRate": to_float(b.get("GSTRate"), 18.0),
    }})
    return ok({"success": True})

@app.delete("/api/billing/products/{prod_id}")
async def billing_delete_product(prod_id: int, user: Optional[str] = Query(None), scope: Optional[str] = Query(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    exists = col("products").count_documents({"Id": prod_id}, limit=1) > 0
    if not exists:
        return err("Product not found", 404)
    record = col("products").find_one({"Id": prod_id}, {"_id": 0, "createdBy": 1}) or {}
    # Scope check: scoped users can only delete their own records
    if scope == "own" and user:
        record_owner = record.get("createdBy", "")
        if record_owner and record_owner != user:
            return err("Access denied — you can only delete products you created.", 403)
    col("products").delete_one({"Id": prod_id})
    return ok({"success": True})

# ─────────────────────────────────────────────
#  BILLING — INVOICE SEQUENCES
# ─────────────────────────────────────────────
# ── Invoice numbering: cancel instead of delete ─────────────────────────────────────────────────────
# An issued invoice keeps its number for ever. Mistakes are fixed by CANCELLING (number kept, record kept,
# marked CANCELLED, left out of totals and reports) rather than deleting, so the series never has silent gaps.
def _inv_prefix(inv_no):
    m = re.match(r'^([A-Za-z]+)\d', (inv_no or '').strip())
    return m.group(1) if m else ''

def _inv_series_regex(inv_no):
    p = _inv_prefix(inv_no)
    return (r'^%s\d' % re.escape(p)) if p else r'^\d'

def _inv_is_nongst(inv_no):
    return _inv_prefix(inv_no).upper() in ("RN", "RUN", "GDN")

async def _caller_username(request: Request):
    try:
        tok = _bearer_token(request)
        u = _db["rio_users"].find_one({"session_token": tok}, {"_id": 0}) if tok else None
        return (u or {}).get("username", "") or ""
    except Exception:
        return ""

@app.post("/api/billing/invoices/mark-issued")
async def billing_mark_invoice_issued(invno: str = Query("")):
    """Called when an invoice is printed / turned into a PDF: from then on it can only be cancelled, not deleted."""
    if not await ensure_db(): return err("Database not connected", 503)
    if not invno: return err("invno required")
    inv = col("sales_invoices").find_one({"InvoiceNo": invno}, {"_id": 0, "Id": 1, "Status": 1, "Issued": 1}, sort=[("Id", DESCENDING)])
    if not inv: return ok({"success": True, "found": False})
    if inv.get("Status") != "Cancelled" and not inv.get("Issued"):
        col("sales_invoices").update_one({"Id": inv["Id"]}, {"$set": {"Issued": True, "IssuedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}})
    return ok({"success": True, "found": True})

@app.get("/api/billing/invoices/gaps")
async def billing_invoice_gaps(fy: str = Query("")):
    """Numbering check: for each series (R01.. / RN01.. / RU01.. ...) in the financial year, which numbers are missing -
    and which numbers are used by MORE THAN ONE invoice (duplicates)."""
    if not await ensure_db(): return err("Database not connected", 503)
    if not fy: fy = current_fy()
    fy_from, fy_to = fy_range(fy)
    rows = list(col("sales_invoices").find({"$or": [{"FY": fy}, {"$and": [{"FY": None}, {"InvoiceDate": {"$gte": fy_from, "$lte": fy_to}}]}]},
                                           {"_id": 0, "Id": 1, "InvoiceNo": 1, "InvoiceDate": 1, "CustomerId": 1, "CustomerName": 1, "TotalAmount": 1, "Status": 1, "Issued": 1, "createdBy": 1}))
    series = {}; by_no = {}
    for r in rows:
        no = (r.get("InvoiceNo") or "").strip()
        if no: by_no.setdefault(no, []).append(r)
        m = re.match(r'^([A-Za-z]+)(\d+)$', no)
        if not m: continue
        d = series.setdefault(m.group(1), {"numbers": set(), "cancelled": set()})
        n = int(m.group(2)); d["numbers"].add(n)
        if r.get("Status") == "Cancelled": d["cancelled"].add(n)
    out = []
    for pfx, d in sorted(series.items()):
        mx = max(d["numbers"])
        out.append({"prefix": pfx, "count": len(d["numbers"]), "max": mx,
                    "missing": ["%s%02d" % (pfx, n) for n in range(1, mx + 1) if n not in d["numbers"]],
                    "cancelled": ["%s%02d" % (pfx, n) for n in sorted(d["cancelled"])]})
    dups = []
    for no, lst in sorted(by_no.items()):
        if len([x for x in lst if x.get("Status") != "Cancelled"]) > 1:      # a number is in conflict only while TWO OR MORE live (not cancelled) invoices use it
            dups.append({"InvoiceNo": no, "invoices": [
                {"Id": x.get("Id"), "InvoiceDate": x.get("InvoiceDate", ""), "CustomerId": x.get("CustomerId", 0), "CustomerName": x.get("CustomerName", ""), "TotalAmount": x.get("TotalAmount", 0),
                 "Status": x.get("Status", "") or "", "Issued": bool(x.get("Issued")), "createdBy": x.get("createdBy", "") or "",
                 # a live copy can be REMOVED when another live copy has the same number and the same customer
                 "canRemove": x.get("Status") != "Cancelled" and any(y is not x and y.get("Status") != "Cancelled" and _same_customer(x, y) for y in lst)}
                for x in sorted(lst, key=lambda x: x.get("Id") or 0)]})
    return JSONResponse(content={"fy": fy, "series": out, "duplicates": dups})

@app.post("/api/billing/invoices/{inv_id}/cancel")
async def billing_cancel_invoice(inv_id: int, request: Request):
    """Cancel an invoice (admin only, reason required). The number and the record are kept."""
    _g = await admin_guard(request)
    if _g: return _g
    b = await request.json()
    reason = (b.get("reason") or "").strip()
    if len(reason) < 3: return err("Please give a reason for cancelling the invoice.", 400)
    inv = col("sales_invoices").find_one({"Id": inv_id}, {"_id": 0})
    if not inv: return err("Invoice not found", 404)
    if inv.get("Status") == "Cancelled": return err("This invoice is already cancelled.", 409)
    inv_no = inv.get("InvoiceNo", "")
    # If ANOTHER live invoice of the same year uses the same number (a duplicate), the sale linked to that number may belong to it - leave the number-only link alone.
    shared = _number_shared(inv)
    linked = _sales_of_invoice(inv, shared)
    col("sales_invoices").update_one({"Id": inv_id}, {"$set": {
        "Status": "Cancelled", "CancelReason": reason, "CancelledBy": await _caller_username(request),
        "CancelledAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "CancelledSalesSNo": linked}})
    # the sale it was made for can be invoiced again (with a NEW number)
    _release_sales(linked)
    return ok({"success": True, "invoiceNo": inv_no, "unlinkedSales": linked, "sharedNumber": shared})

def _same_customer(a, b):
    """same customer = same customer id, or the same name (ignoring case and extra spaces)"""
    ia, ib = a.get("CustomerId"), b.get("CustomerId")
    if ia and ib and str(ia) == str(ib): return True
    na = re.sub(r"\s+", " ", str(a.get("CustomerName") or "").strip()).lower()
    nb = re.sub(r"\s+", " ", str(b.get("CustomerName") or "").strip()).lower()
    return bool(na) and na == nb

@app.post("/api/billing/invoices/{inv_id}/remove-duplicate")
async def billing_remove_duplicate_invoice(inv_id: int, request: Request):
    """Admin only. Remove one copy of an invoice that exists TWICE for the same customer under the same number.
    Allowed only while another live (not cancelled) invoice with the same number AND the same customer remains.
    The removed copy (with its lines) is kept in the 'removed_invoices' table; sales stay linked (the number is still used)."""
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    inv = col("sales_invoices").find_one({"Id": inv_id}, {"_id": 0})
    if inv is None: return err("Invoice not found", 404)
    if inv.get("Status") == "Cancelled": return err("A cancelled invoice is kept for the record and cannot be removed.", 409)
    inv_no = (inv.get("InvoiceNo") or "").strip()
    fy = inv.get("FY") or fy_from_date((inv.get("InvoiceDate") or "")[:10])
    f0, f1 = fy_range(fy)
    others = list(col("sales_invoices").find({"InvoiceNo": inv_no, "Id": {"$ne": inv_id}, "Status": {"$ne": "Cancelled"},
                  "$or": [{"FY": fy}, {"$and": [{"FY": None}, {"InvoiceDate": {"$gte": f0, "$lte": f1}}]}]}, {"_id": 0}))
    twins = [o for o in others if _same_customer(inv, o)]
    if not twins:
        return err("No other invoice with the same number AND the same customer exists, so this is not a duplicate. If it is a different bill, give it a new number instead.", 409)
    items = list(col("sales_items").find({"InvoiceId": inv_id}, {"_id": 0}))
    col("removed_invoices").insert_one({"RemovedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "RemovedBy": await _caller_username(request),
                                        "Reason": "duplicate (same number and same customer)", "WasPrinted": bool(inv.get("Issued")), "KeptIds": [t.get("Id") for t in twins],
                                        "Invoice": inv, "Items": items})
    col("sales_items").delete_many({"InvoiceId": inv_id})
    col("sales_invoices").delete_one({"Id": inv_id})
    return ok({"success": True, "invoiceNo": inv_no, "removedId": inv_id, "keptIds": [t.get("Id") for t in twins]})

@app.post("/api/billing/invoices/{inv_id}/renumber")
async def billing_renumber_invoice(inv_id: int, request: Request):
    """Admin only. Give ONE invoice, whose number is shared with another invoice, the next free number of its series.
    Refused when the number is not actually shared, and for cancelled invoices (they keep their number)."""
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    inv = col("sales_invoices").find_one({"Id": inv_id}, {"_id": 0})
    if inv is None: return err("Invoice not found", 404)
    if inv.get("Status") == "Cancelled": return err("A cancelled invoice keeps its number.", 409)
    old_no = (inv.get("InvoiceNo") or "").strip()
    if not old_no: return err("This invoice has no number.", 400)
    fy = inv.get("FY") or fy_from_date((inv.get("InvoiceDate") or "")[:10])
    f0, f1 = fy_range(fy)
    others = list(col("sales_invoices").find({"InvoiceNo": old_no, "Id": {"$ne": inv_id}, "Status": {"$ne": "Cancelled"},
                  "$or": [{"FY": fy}, {"$and": [{"FY": None}, {"InvoiceDate": {"$gte": f0, "$lte": f1}}]}]}, {"_id": 0, "Id": 1}))
    if not others: return err("Number " + old_no + " is not shared with another live invoice, so there is nothing to renumber.", 409)
    new_no = next_invoice_no("NonGST" if _inv_is_nongst(old_no) else "GST", fy)
    # sales are linked to an invoice by its number; with a shared number we cannot tell which sale belongs to which invoice, so they are left alone and reported
    linked = [r.get("SNo") for r in col("sales_records").find({"InvoiceNo": old_no}, {"_id": 0, "SNo": 1})]
    col("sales_invoices").update_one({"Id": inv_id}, {"$set": {"InvoiceNo": new_no, "FY": fy, "RenumberedFrom": old_no,
        "RenumberedBy": await _caller_username(request), "RenumberedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}})
    return ok({"success": True, "oldNo": old_no, "newNo": new_no, "linkedSales": linked})

@app.get("/api/billing/invoices/peek")
async def billing_invoice_peek(type: str = Query("GST"), fy: str = Query("")):
    if not fy: fy = current_fy()
    return JSONResponse(content={"invoiceNo": next_invoice_no(type, fy)})

@app.get("/api/billing/invoices/next")
async def billing_invoice_next(type: str = Query("GST"), fy: str = Query("")):
    if not fy: fy = current_fy()
    return JSONResponse(content={"invoiceNo": next_invoice_no(type, fy)})

@app.post("/api/billing/invoices/resetsequence")
async def billing_reset_sequence(type: str = Query("GST")):
    return ok({"success": True, "type": type})

# ─────────────────────────────────────────────
#  BILLING — INVOICES
# ─────────────────────────────────────────────
@app.get("/api/billing/invoices/byno")
async def billing_invoice_byno(invno: str = Query(""), fy: str = Query("")):
    if not invno: return err("invno required")
    query = {"InvoiceNo": invno}
    if fy:
        fy_from, fy_to = fy_range(fy)
        query["InvoiceDate"] = {"$gte": fy_from, "$lte": fy_to}
    inv = col("sales_invoices").find_one(query, {"_id": 0}, sort=[("Id", DESCENDING)])
    if not inv: return err("Not found", 404)
    inv_id = inv.get("Id")
    items = list(col("sales_items").find({"InvoiceId": inv_id}, {"_id": 0}).sort("SNo", ASCENDING))
    # Fetch customer details
    cust = {}
    if inv.get("CustomerId"):
        c = shared_col("rio_clients").find_one({"Id": inv["CustomerId"]}, {"_id": 0})
        if c:
            cust = {"CustomerAddress": c.get("BillToAddress",""), "CustomerState": c.get("State",""),
                    "CustomerStateCode": c.get("StateCode",""), "CustomerMobile": c.get("Mobile",""),
                    "CustomerGST": c.get("GSTNo",""), "CustomerEmail": c.get("Email","")}
    # Keep InvoiceDate as the raw YYYY-MM-DD stored in MongoDB. Previously
    # this was reformatted to DD-MM-YYYY, which broke the edit form's date
    # input (which requires YYYY-MM-DD) and is unreliable for fd()'s
    # new Date(d) parsing on the frontend (DD-MM-YYYY is ambiguous/invalid
    # in JS Date parsing across browsers).
    return JSONResponse(content={**inv, **cust, "Items": items})

@app.get("/api/billing/invoices")
async def billing_get_invoices(
    page: int = Query(1), pageSize: int = Query(50),
    fr: Optional[str] = Query(None, alias="from"), to: Optional[str] = Query(None),
    type: Optional[str] = Query(None), q: Optional[str] = Query(None),
    scope: Optional[str] = Query(None), user: Optional[str] = Query(None),
    includeCancelled: int = Query(0)
):
    pageSize = max(1, min(pageSize, 500))
    query = {}
    if fr or to:
        query["InvoiceDate"] = {}
        if fr: query["InvoiceDate"]["$gte"] = fr
        if to: query["InvoiceDate"]["$lte"] = to
    if type == "GST":    query["BillingType"] = {"$in": ["GST", "IGST"]}
    if type == "NONGST": query["BillingType"] = "NON-GST"
    if q:
        # Also search by product name — find invoice IDs that have matching items
        matching_item_inv_ids = [
            r["InvoiceId"] for r in col("sales_items").find(
                {"ProductName": {"$regex": q, "$options": "i"}}, {"InvoiceId": 1, "_id": 0}
            )
        ]
        query["$or"] = [
            {"CustomerName": {"$regex": q, "$options": "i"}},
            {"InvoiceNo":    {"$regex": q, "$options": "i"}},
            {"Id":           {"$in": matching_item_inv_ids}},
        ]
    if scope == "own" and user: query["createdBy"] = user
    if not includeCancelled: query["Status"] = {"$ne": "Cancelled"}   # cancelled invoices stay out of totals and reports
    total = col("sales_invoices").count_documents(query)
    skip  = (page - 1) * pageSize
    rows  = list(col("sales_invoices").find(query, {"_id": 0, "Id":1,"InvoiceNo":1,"InvoiceDate":1,"CustomerName":1,"BillingType":1,"SubTotal":1,"CGST":1,"SGST":1,"IGST":1,"TotalAmount":1,"Counter":1,"PaymentTerms":1,"createdBy":1,"CustomerGST":1,"PlaceOfSupply":1,"Status":1,"CancelReason":1,"CancelledAt":1,"CancelledBy":1,"Issued":1})
                .sort([("InvoiceDate", DESCENDING), ("Id", DESCENDING)]).skip(skip).limit(pageSize))
    
    # Build product HSN lookup map (Name/PrintName → HSN)
    hsn_lookup = {}
    try:
        for prod in col("products").find({}, {"_id": 0, "Name": 1, "PrintName": 1, "HSN": 1}):
            hsn = prod.get("HSN", "")
            if prod.get("Name"):  hsn_lookup[prod["Name"].strip().lower()] = hsn
            if prod.get("PrintName"): hsn_lookup[prod["PrintName"].strip().lower()] = hsn
    except Exception:
        pass

    # Fetch HSN and Qty from sales_items for each invoice
    processed_rows = []
    for r in rows:
        row_data = dict(r)
        row_data["HSN"] = ""
        row_data["Quantity"] = 0

        # Get first item from sales_items collection
        item = col("sales_items").find_one({"InvoiceId": r.get("Id")}, {"_id": 0, "HSN": 1, "Qty": 1, "ProductName": 1, "Description": 1})
        if item:
            hsn = (item.get("HSN") or "").strip()
            # If HSN empty in item, look up from product catalog
            if not hsn:
                pname = (item.get("ProductName") or item.get("Description") or "").strip().lower()
                hsn = hsn_lookup.get(pname, "")
            row_data["HSN"] = hsn
            row_data["Quantity"] = to_float(item.get("Qty", 0), 0)

        processed_rows.append(row_data)
    
    return JSONResponse(content={"data": processed_rows, "total": total, "page": page, "pageSize": pageSize})

@app.post("/api/admin/backfill-hsn")
async def backfill_hsn():
    """One-time fix for invoices/sales created before HSN capture existed.
    Matches each old line item to the product catalog by ProductId first
    (most reliable), falling back to a case-insensitive name match, and
    fills in HSN wherever a match with a real HSN value is found. Items
    whose product has no HSN in the catalog either are left as-is and
    reported separately, since there's nothing to backfill them from."""
    if not await ensure_db(): return err("Database not connected", 503)

    products = list(col("products").find({}, {"_id": 0, "Id": 1, "Name": 1, "PrintName": 1, "HSN": 1}))
    by_id = {str(p.get("Id")): p.get("HSN", "") for p in products if p.get("Id")}
    by_name = {}
    for p in products:
        hsn = p.get("HSN", "")
        if not hsn:
            continue
        for key in (p.get("Name", ""), p.get("PrintName", "")):
            k = (key or "").strip().lower()
            if k:
                by_name[k] = hsn

    def resolve_hsn(product_id, product_name):
        hsn = by_id.get(str(product_id), "")
        if hsn:
            return hsn
        return by_name.get((product_name or "").strip().lower(), "")

    results = {}
    for coll_name, is_invoice_items in [("sales_items", True), ("sales_records", False)]:
        fixed = 0
        unmatched = 0
        if is_invoice_items:
            for doc in col(coll_name).find({"$or": [{"HSN": ""}, {"HSN": {"$exists": False}}]}):
                hsn = resolve_hsn(doc.get("ProductId"), doc.get("ProductName"))
                if hsn:
                    col(coll_name).update_one({"_id": doc["_id"]}, {"$set": {"HSN": hsn}})
                    fixed += 1
                elif doc.get("ProductName"):
                    unmatched += 1
        else:
            for doc in col(coll_name).find({"Items": {"$exists": True, "$ne": []}}):
                items = doc.get("Items") or []
                changed = False
                for it in items:
                    if it.get("HSN"):
                        continue
                    hsn = resolve_hsn(it.get("ProductId"), it.get("ProductName"))
                    if hsn:
                        it["HSN"] = hsn
                        changed = True
                        fixed += 1
                    elif it.get("ProductName"):
                        unmatched += 1
                if changed:
                    col(coll_name).update_one({"_id": doc["_id"]}, {"$set": {"Items": items}})
        results[coll_name] = {"fixed": fixed, "still_unmatched_no_catalog_hsn": unmatched}

    return ok(results)

@app.get("/api/billing/invoices/{inv_id}")
async def billing_get_invoice(inv_id: int):
    r = col("sales_invoices").find_one({"Id": inv_id}, {"_id": 0})
    if not r: return err("Invoice not found", 404)
    # Include line items and customer details in the same response so the
    # frontend doesn't need a second round-trip (to /byno) just to get them —
    # that extra call was adding a real, avoidable delay every time an
    # invoice was opened for editing.
    items = list(col("sales_items").find({"InvoiceId": inv_id}, {"_id": 0}).sort("SNo", ASCENDING))
    cust = {}
    if r.get("CustomerId"):
        c = shared_col("rio_clients").find_one({"Id": r["CustomerId"]}, {"_id": 0})
        if c:
            cust = {"CustomerAddress": c.get("BillToAddress",""), "CustomerState": c.get("State",""),
                    "CustomerStateCode": c.get("StateCode",""), "CustomerMobile": c.get("Mobile",""),
                    "CustomerGST": c.get("GSTNo",""), "CustomerEmail": c.get("Email","")}
    return JSONResponse(content={**r, **cust, "Items": items})

@app.post("/api/billing/invoices")
async def billing_post_invoice(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    inv_no = (b.get("InvoiceNo") or "").strip()
    if not inv_no: return err("InvoiceNo required")
    raw_date = b.get("InvoiceDate", "")
    try:
        inv_date = datetime.strptime(raw_date[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
    except:
        inv_date = datetime.now().strftime("%Y-%m-%d")
    fy = fy_from_date(inv_date)
    _f0, _f1 = fy_range(fy)
    if col("sales_invoices").find_one({"InvoiceNo": inv_no, "$or": [{"FY": fy}, {"$and": [{"FY": None}, {"InvoiceDate": {"$gte": _f0, "$lte": _f1}}]}]}, {"_id": 0, "Id": 1}):
        _nx = next_invoice_no("NonGST" if _inv_is_nongst(inv_no) else "GST", fy)
        return err(f"Invoice number {inv_no} is already used by another invoice (someone may have just saved it). The next free number is {_nx} - refresh the number and save again.", 409)
    # ---- an invoice made FROM a sales entry (SalesSNo): one sales entry, one invoice ----
    sales_sno = to_int(b.get("SalesSNo"), 0)
    sale, prev_link = None, None
    if sales_sno:
        sale = col("sales_records").find_one({"SNo": sales_sno}, {"_id": 0, "SNo": 1, "InvoiceNo": 1, "InvoiceId": 1, "OrderDate": 1, "Customer": 1})
        if sale:
            prev_link = sale.get("InvoiceNo")
            have = _linked_invoice(sale)
            if have and have.get("Status") != "Cancelled":
                return err2(f"Invoice {have.get('InvoiceNo')} was already generated for this sales entry. A new one can be made only after that invoice is deleted.", 409,
                            alreadyGenerated=True, invoiceNo=have.get("InvoiceNo"), invoiceId=have.get("Id"), invoiceDate=have.get("InvoiceDate"), fy=_inv_fy(have))
    new_id = next_id("sales_invoices")
    doc = {
        "Id": new_id, "Branch": "HO", "InvoiceNo": inv_no, "InvoiceDate": inv_date,
        "createdBy": (b.get("createdBy") or "").strip(),
        "CustomerId": to_int(b.get("CustomerId"), 0),
        "CustomerName": b.get("CustomerName",""), "BillingType": b.get("BillingType",""),
        "CustomerGST": b.get("CustomerGST",""),
        "PlaceOfSupply": b.get("PlaceOfSupply",""), "PlaceOfSupplyCode": b.get("PlaceOfSupplyCode",""),
        "SubTotal": to_float(b.get("SubTotal"),0), "CGST": to_float(b.get("CGST"),0),
        "SGST": to_float(b.get("SGST"),0), "IGST": to_float(b.get("IGST"),0),
        "TotalAmount": to_float(b.get("TotalAmount"),0),
        "Counter": b.get("Counter",""), "PaymentTerms": b.get("PaymentTerms",""), "FY": fy
    }
    col("sales_invoices").insert_one(doc)
    sno = 1
    for item in (b.get("Items") or []):
        if not item: continue
        qty = to_float(item.get("Qty"),0); rate = to_float(item.get("Rate"),0)
        tv  = to_float(item.get("TaxableValue"), qty*rate if qty and rate else 0)
        it  = to_float(item.get("Total"), tv)
        if not item.get("ProductName") and not tv: continue
        col("sales_items").insert_one({
            "InvoiceId": new_id, "SNo": sno,
            "ProductName": item.get("ProductName",""), "HSN": item.get("HSN",""),
            "Qty": qty, "Rate": rate, "TaxableValue": tv,
            "GSTRate": to_float(item.get("GSTRate"),0), "Total": it,
            "SizeNotes": item.get("SizeNotes","")
        })
        sno += 1
    if sale is not None:
        # link the sales entry to this invoice, but only if nobody linked it in the meantime (two clicks, two users): the filter is the value we read
        r = col("sales_records").update_one({"SNo": sales_sno, "InvoiceNo": prev_link}, {"$set": {"InvoiceNo": inv_no, "InvoiceId": new_id}})
        if getattr(r, "matched_count", 1) == 0:
            col("sales_items").delete_many({"InvoiceId": new_id}); col("sales_invoices").delete_one({"Id": new_id})          # undo ours
            now = col("sales_records").find_one({"SNo": sales_sno}, {"_id": 0, "SNo": 1, "InvoiceNo": 1, "InvoiceId": 1, "OrderDate": 1}) or {}
            have = _linked_invoice(now) or {}
            return err2(f"Invoice {have.get('InvoiceNo') or now.get('InvoiceNo') or ''} was already generated for this sales entry.", 409, alreadyGenerated=True,
                        invoiceNo=have.get("InvoiceNo") or now.get("InvoiceNo") or "", invoiceId=have.get("Id"), invoiceDate=have.get("InvoiceDate"), fy=_inv_fy(have) if have else "")
    return ok({"success": True, "id": new_id, "invoiceNo": inv_no, "invoiceDate": inv_date, "fy": fy})


@app.patch("/api/billing/invoices/{inv_id}/refresh-customer")
async def refresh_invoice_customer(inv_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    exists = col("sales_invoices").count_documents({"Id": inv_id}, limit=1) > 0
    if not exists: return err("Invoice not found", 404)
    inv = col("sales_invoices").find_one({"Id": inv_id}, {"_id": 0, "CustomerId": 1}) or {}
    cust_id = inv.get("CustomerId")
    if not cust_id: return err("No customer linked to this invoice", 400)
    cust = shared_col("rio_clients").find_one({"Id": cust_id}, {"_id": 0})
    if not cust: return err("Customer not found", 404)
    update = {
        "CustomerName":    cust.get("Name") or cust.get("ClientName") or "",
        "CustomerGST":     cust.get("GSTNo") or cust.get("GSTIN") or "",
        "CustomerMobile":  cust.get("Mobile") or cust.get("Phone") or "",
        "CustomerEmail":   cust.get("Email") or "",
        "BillToAddress":   cust.get("BillToAddress") or cust.get("Address") or "",
        "ShipToAddress":   cust.get("ShipToAddress") or cust.get("BillToAddress") or cust.get("Address") or "",
        "PlaceOfSupply":   cust.get("State") or "",
    }
    col("sales_invoices").update_one({"Id": inv_id}, {"$set": update})
    return ok({"success": True, "updated": update})

@app.patch("/api/quotations/{qid}/refresh-customer")
async def refresh_quotation_customer(qid: str):
    if not await ensure_db(): return err("Database not connected", 503)
    try: qid_int = int(qid)
    except: qid_int = None
    query = {"Id": qid_int} if qid_int else {"_id": __import__("bson").ObjectId(qid)}
    exists = col("quotations").count_documents(query, limit=1) > 0
    if not exists: return err("Quotation not found", 404)
    quot = col("quotations").find_one(query, {"_id": 0, "CustomerId": 1, "CustomerName": 1}) or {}
    cust_id = quot.get("CustomerId")
    cust = None
    if cust_id:
        cust = shared_col("rio_clients").find_one({"Id": cust_id}, {"_id": 0})
    if not cust:
        # Quotations created by typing a customer name (e.g. from the mobile
        # "New Quote" form) never get a CustomerId — fall back to a
        # case-insensitive name match so Update still works for them.
        cust_name = (quot.get("CustomerName") or "").strip()
        if not cust_name: return err("No customer linked to this quotation", 400)
        import re as _re
        cust = shared_col("rio_clients").find_one(
            {"Name": {"$regex": f"^{_re.escape(cust_name)}$", "$options": "i"}},
            {"_id": 0}
        )
        if not cust:
            return err("No matching customer record found for '" + cust_name + "'", 404)
    update = {
        "CustomerName":   cust.get("Name") or cust.get("ClientName") or "",
        "CustomerGST":    cust.get("GSTNo") or cust.get("GSTIN") or "",
        "CustomerMobile": cust.get("Mobile") or cust.get("Phone") or "",
        "CustomerEmail":  cust.get("Email") or "",
        "BillToAddress":  cust.get("BillToAddress") or cust.get("Address") or "",
        "ShipToAddress":  cust.get("ShipToAddress") or cust.get("BillToAddress") or cust.get("Address") or "",
        "PlaceOfSupply":  cust.get("State") or "",
    }
    col("quotations").update_one(query, {"$set": update})
    return ok({"success": True, "updated": update})

# Alias with /billing/ prefix so mobile can use a consistent URL pattern
@app.patch("/api/billing/quotations/{qid}/refresh-customer")
async def billing_refresh_quotation_customer(qid: str):
    return await refresh_quotation_customer(qid)

# Alias without /billing/ prefix for invoice (was missing — needed for mobile Update button)
@app.patch("/api/invoices/{inv_id}/refresh-customer")
async def refresh_invoice_customer_alias(inv_id: int):
    return await refresh_invoice_customer(inv_id)

@app.put("/api/billing/invoices/{inv_id}")
async def billing_put_invoice(inv_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    _cur = col("sales_invoices").find_one({"Id": inv_id}, {"_id": 0})
    if _cur is None: return err("Invoice not found", 404)      # NB: a found invoice with no Status field comes back as {} (falsy) - so test for None, not "not _cur"
    if _cur.get("Status") == "Cancelled": return err("This invoice is cancelled and cannot be edited.", 409)
    # an invoice that was printed / shared is LOCKED: only an admin may change it, and every such change is written to 'invoice_edit_log'
    if _cur.get("Issued") and await admin_guard(request):
        return err(f"Invoice {_cur.get('InvoiceNo','')} was already printed or shared, so it is locked: only an admin can change it. Ask an admin, or Cancel it (the number is kept) and make a new one.", 403)
    b = await request.json()
    if _cur.get("Issued"):
        try:
            _keep = ("InvoiceDate", "CustomerName", "BillingType", "SubTotal", "CGST", "SGST", "IGST", "TotalAmount", "PaymentTerms")
            col("invoice_edit_log").insert_one({
                "EditedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "EditedBy": await _caller_username(request),
                "InvoiceId": inv_id, "InvoiceNo": _cur.get("InvoiceNo", ""),
                "Before": {k: _cur.get(k) for k in _keep}, "After": {k: b.get(k) for k in _keep},
                "ItemsAfter": len([i for i in (b.get("Items") or []) if i])})
        except Exception:
            pass                                                           # the log must never stop a legitimate correction
    raw_date = b.get("InvoiceDate","")
    try: inv_date = datetime.strptime(raw_date[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
    except: inv_date = datetime.now().strftime("%Y-%m-%d")
    col("sales_invoices").update_one({"Id": inv_id}, {"$set": {
        "InvoiceDate": inv_date, "FY": fy_from_date(inv_date),
        "CustomerId": to_int(b.get("CustomerId"),0),
        "CustomerName": b.get("CustomerName",""), "BillingType": b.get("BillingType",""),
        "CustomerGST": b.get("CustomerGST",""),
        "PlaceOfSupply": b.get("PlaceOfSupply",""), "PlaceOfSupplyCode": b.get("PlaceOfSupplyCode",""),
        "SubTotal": to_float(b.get("SubTotal"),0), "CGST": to_float(b.get("CGST"),0),
        "SGST": to_float(b.get("SGST"),0), "IGST": to_float(b.get("IGST"),0),
        "TotalAmount": to_float(b.get("TotalAmount"),0),
        "Counter": b.get("Counter",""), "PaymentTerms": b.get("PaymentTerms",""),
    }})
    col("sales_items").delete_many({"InvoiceId": inv_id})
    sno = 1
    for item in (b.get("Items") or []):
        if not item: continue
        qty = to_float(item.get("Qty"),0); rate = to_float(item.get("Rate"),0)
        tv  = to_float(item.get("TaxableValue"), qty*rate if qty and rate else 0)
        it  = to_float(item.get("Total"), tv)
        if not item.get("ProductName") and not tv: continue
        col("sales_items").insert_one({
            "InvoiceId": inv_id, "SNo": sno,
            "ProductName": item.get("ProductName",""), "HSN": item.get("HSN",""),
            "Qty": qty, "Rate": rate, "TaxableValue": tv,
            "GSTRate": to_float(item.get("GSTRate"),0), "Total": it,
            "SizeNotes": item.get("SizeNotes","")
        })
        sno += 1
    inv_no = col("sales_invoices").find_one({"Id": inv_id}, {"InvoiceNo": 1})
    return ok({"success": True, "id": inv_id, "invoiceNo": inv_no.get("InvoiceNo","") if inv_no else ""})

@app.get("/api/billing/invoices/edit-log")
async def billing_invoice_edit_log(limit: int = Query(200)):
    """Who changed a printed / shared invoice, when, and what it was before."""
    if not await ensure_db(): return err("Database not connected", 503)
    rows = list(col("invoice_edit_log").find({}, {"_id": 0}).sort("EditedAt", -1).limit(max(1, min(limit, 1000))))
    return ok({"rows": rows})

@app.delete("/api/billing/invoices/{inv_id}")
async def billing_delete_invoice(inv_id: int, request: Request, confirmPrinted: int = Query(0)):
    """Delete the MOST RECENT invoice of its series (a mistake should not use up a number).
    An invoice that was already printed or shared can be deleted only by an admin who confirms it (confirmPrinted=1).
    Every deleted invoice (with its lines) is kept in the 'removed_invoices' table, so it can be recovered.
    Anything that is not the most recent invoice of its series is cancelled instead (see /cancel), which keeps the number."""
    if not await ensure_db(): return err("Database not connected", 503)
    inv = col("sales_invoices").find_one({"Id": inv_id}, {"_id": 0})
    if inv is None: return err("Invoice not found", 404)
    inv_no = inv.get("InvoiceNo", "")
    if inv.get("Status") == "Cancelled":
        return err("A cancelled invoice is kept for the record and cannot be deleted.", 409)
    latest = col("sales_invoices").find_one({"InvoiceNo": {"$regex": _inv_series_regex(inv_no)}}, {"_id": 0, "Id": 1}, sort=[("Id", DESCENDING)])
    if not latest or latest.get("Id") != inv_id:
        return err("Only the most recent invoice in this series can be deleted. Use Cancel for an older one.", 403)
    if inv.get("Issued"):
        if await admin_guard(request):                                     # not an admin
            return err(f"Invoice {inv_no} was already printed or shared, so only an admin can delete it. Ask an admin, or use Cancel (the number is kept).", 403)
        if not confirmPrinted:
            return err(f"Invoice {inv_no} was already printed or shared - please confirm that you really want to delete it (a customer may hold a copy).", 409)
    items = list(col("sales_items").find({"InvoiceId": inv_id}, {"_id": 0}))
    col("removed_invoices").insert_one({"RemovedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "RemovedBy": await _caller_username(request),
                                        "Reason": "deleted (most recent invoice of its series)", "WasPrinted": bool(inv.get("Issued")), "Invoice": inv, "Items": items})
    col("sales_items").delete_many({"InvoiceId": inv_id})
    col("sales_invoices").delete_one({"Id": inv_id})
    still_used = _number_shared(inv)                                       # another live invoice of the SAME year has this number
    _release_sales(_sales_of_invoice(inv, still_used))                     # the sale can be invoiced again (exact link by Id; older links only within the same year)
    return ok({"success": True, "invoiceNo": inv_no, "wasPrinted": bool(inv.get("Issued")), "sharedNumber": still_used})

# ─────────────────────────────────────────────
#  BILLING — QUOTATIONS
# ─────────────────────────────────────────────
@app.get("/api/billing/quotations/peek")
async def billing_quotation_peek(type: str = Query("GST"), fy: str = Query("")):
    if not fy: fy = current_fy()
    return JSONResponse(content={"quotationNo": next_quotation_no(type, fy)})

@app.get("/api/billing/quotations/next")
async def billing_quotation_next(type: str = Query("GST"), fy: str = Query("")):
    if not fy: fy = current_fy()
    return JSONResponse(content={"quotationNo": next_quotation_no(type, fy)})

@app.get("/api/billing/quotations/byno")
async def billing_quotation_byno(qno: str = Query("")):
    if not qno: return err("qno required")
    q = col("quotations").find_one({"QuotationNo": qno}, {"_id": 0})
    if not q: return err("Not found", 404)
    q_id = q.get("Id")
    items = list(col("quotation_items").find({"QuotationId": q_id}, {"_id": 0}).sort("SNo", ASCENDING))
    # Keep QuotationDate/ValidTill as raw YYYY-MM-DD from MongoDB. Previously
    # reformatted to DD-MM-YYYY, which broke the edit form's date input
    # (requires YYYY-MM-DD) and is unreliable for fd()'s new Date(d) parsing
    # on the frontend.
    return JSONResponse(content={**q, "Items": items})

@app.get("/api/billing/quotations")
async def billing_get_quotations(
    page: int = Query(1), pageSize: int = Query(50),
    fr: Optional[str] = Query(None, alias="from"), to: Optional[str] = Query(None),
    type: Optional[str] = Query(None), q: Optional[str] = Query(None),
    scope: Optional[str] = Query(None), user: Optional[str] = Query(None),
    mobile: Optional[str] = Query(None)
):
    pageSize = max(1, min(pageSize, 500))
    query = {}
    if fr or to:
        query["QuotationDate"] = {}
        if fr: query["QuotationDate"]["$gte"] = fr
        if to: query["QuotationDate"]["$lte"] = to
    if type == "GST":    query["BillingType"] = {"$in": ["GST","IGST"]}
    if type == "NONGST": query["BillingType"] = "NON-GST"
    if q:
        # Also search by product name — find quotation IDs that have matching items
        matching_item_quot_ids = [
            r["QuotationId"] for r in col("quotation_items").find(
                {"ProductName": {"$regex": q, "$options": "i"}}, {"QuotationId": 1, "_id": 0}
            )
        ]
        query["$or"] = [
            {"CustomerName":  {"$regex": q, "$options": "i"}},
            {"QuotationNo":   {"$regex": q, "$options": "i"}},
            {"Id":            {"$in": matching_item_quot_ids}},
        ]
    if scope == "own" and user: query["createdBy"] = user
    if mobile == "true": query["mobile_visible"] = True
    total = col("quotations").count_documents(query)
    skip  = (page - 1) * pageSize
    rows  = list(col("quotations").find(query, {"_id": 0})
                .sort([("QuotationDate", DESCENDING), ("Id", DESCENDING)]).skip(skip).limit(pageSize))
    return JSONResponse(content={"data": rows, "total": total, "page": page, "pageSize": pageSize})

@app.get("/api/billing/quotations/{quot_id}")
async def billing_get_quotation(quot_id: int):
    q = col("quotations").find_one({"Id": quot_id}, {"_id": 0})
    if not q: return err("Quotation not found", 404)
    items = list(col("quotation_items").find({"QuotationId": quot_id}, {"_id": 0}).sort("SNo", ASCENDING))
    return JSONResponse(content={**q, "Items": items})

@app.post("/api/billing/quotations")
async def billing_post_quotation(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    q_no = (b.get("QuotationNo") or "").strip()
    if not q_no: return err("QuotationNo required")
    try: q_date = datetime.strptime(b.get("QuotationDate","")[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
    except: q_date = datetime.now().strftime("%Y-%m-%d")
    try: vt = datetime.strptime(b.get("ValidTill","")[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
    except: vt = q_date
    new_id = next_id("quotations")
    doc = {
        "Id": new_id, "QuotationNo": q_no, "QuotationDate": q_date,
        "createdBy": (b.get("createdBy") or "").strip(),
        "CustomerId": to_int(b.get("CustomerId"),0),
        "CustomerName": b.get("CustomerName",""), "BillingType": b.get("BillingType",""),
        "PlaceOfSupply": b.get("PlaceOfSupply",""), "PlaceOfSupplyCode": b.get("PlaceOfSupplyCode",""),
        "SubTotal": to_float(b.get("SubTotal"),0), "CGST": to_float(b.get("CGST"),0),
        "SGST": to_float(b.get("SGST"),0), "IGST": to_float(b.get("IGST"),0),
        "TotalAmount": to_float(b.get("TotalAmount"),0),
        "PaymentTerms": b.get("PaymentTerms",""), "ValidTill": vt
    }
    col("quotations").insert_one(doc)
    sno = 1
    for item in (b.get("Items") or []):
        if not item: continue
        qty = to_float(item.get("Qty"),0); rate = to_float(item.get("Rate"),0)
        tv  = to_float(item.get("TaxableValue"), qty*rate if qty and rate else 0)
        it  = to_float(item.get("Total"), tv)
        if not item.get("ProductName") and not tv: continue
        col("quotation_items").insert_one({
            "QuotationId": new_id, "SNo": sno,
            "ProductName": item.get("ProductName",""), "HSN": item.get("HSN",""),
            "Qty": qty, "Rate": rate, "TaxableValue": tv,
            "GSTRate": to_float(item.get("GSTRate"),0), "Total": it,
            "SizeNotes": item.get("SizeNotes","")
        })
        sno += 1
    return ok({"success": True, "id": new_id, "quotationNo": q_no})


@app.put("/api/billing/quotations/{quot_id}")
async def billing_put_quotation(quot_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    q_no = (b.get("QuotationNo") or "").strip()
    if not q_no: return err("QuotationNo required")
    try: q_date = datetime.strptime(b.get("QuotationDate","")[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
    except: q_date = datetime.now().strftime("%Y-%m-%d")
    try: vt = datetime.strptime(b.get("ValidTill","")[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
    except: vt = q_date
    update_doc = {
        "QuotationNo": q_no, "QuotationDate": q_date,
        "CustomerId": to_int(b.get("CustomerId"),0),
        "CustomerName": b.get("CustomerName",""), "BillingType": b.get("BillingType",""),
        "PlaceOfSupply": b.get("PlaceOfSupply",""), "PlaceOfSupplyCode": b.get("PlaceOfSupplyCode",""),
        "SubTotal": to_float(b.get("SubTotal"),0), "CGST": to_float(b.get("CGST"),0),
        "SGST": to_float(b.get("SGST"),0), "IGST": to_float(b.get("IGST"),0),
        "TotalAmount": to_float(b.get("TotalAmount"),0),
        "PaymentTerms": b.get("PaymentTerms",""), "ValidTill": vt
    }
    col("quotations").update_one({"Id": quot_id}, {"$set": update_doc})
    # Replace items
    col("quotation_items").delete_many({"QuotationId": quot_id})
    sno = 1
    for item in (b.get("Items") or []):
        if not item: continue
        qty = to_float(item.get("Qty"),0); rate = to_float(item.get("Rate"),0)
        tv  = to_float(item.get("TaxableValue"), qty*rate if qty and rate else 0)
        it  = to_float(item.get("Total"), tv)
        if not item.get("ProductName") and not tv: continue
        col("quotation_items").insert_one({
            "QuotationId": quot_id, "SNo": sno,
            "ProductName": item.get("ProductName",""), "HSN": item.get("HSN",""),
            "Qty": qty, "Rate": rate, "TaxableValue": tv,
            "GSTRate": to_float(item.get("GSTRate"),0), "Total": it,
            "SizeNotes": item.get("SizeNotes","")
        })
        sno += 1
    return ok({"success": True, "quotationNo": q_no})

@app.delete("/api/billing/quotations/{quot_id}")
async def billing_delete_quotation(quot_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    # Find this quotation first to determine its series (GST vs Non-GST)
    quot_exists = col("quotations").count_documents({"Id": quot_id}, limit=1) > 0
    if not quot_exists:
        return err("Quotation not found", 404)
    this_quot = col("quotations").find_one({"Id": quot_id}, {"QuotationNo": 1}) or {}
    qno = this_quot.get("QuotationNo", "")
    # Find the latest quotation in the SAME series
    if qno.startswith("QN"):
        latest = col("quotations").find_one({"QuotationNo": {"$regex": r"^QN"}}, sort=[("Id", DESCENDING)])
    else:
        latest = col("quotations").find_one({"QuotationNo": {"$regex": r"^Q\d"}}, sort=[("Id", DESCENDING)])
    if not latest or latest.get("Id") != quot_id:
        return err("Only the most recent quotation in this series can be deleted.", 403)
    col("quotation_items").delete_many({"QuotationId": quot_id})
    col("quotations").delete_one({"Id": quot_id})
    return ok({"success": True})

# ─────────────────────────────────────────────
#  BILLING — REPORTS
# ─────────────────────────────────────────────
@app.get("/api/billing/reports/sales")
async def billing_reports_sales(
    fr: Optional[str] = Query(None, alias="from"), to: Optional[str] = Query(None),
    type: Optional[str] = Query(None)
):
    query = {}
    if fr or to:
        query["InvoiceDate"] = {}
        if fr: query["InvoiceDate"]["$gte"] = fr
        if to: query["InvoiceDate"]["$lte"] = to
    if type == "GST":    query["BillingType"] = {"$in": ["GST","IGST"]}
    if type == "NONGST": query["BillingType"] = "NON-GST"
    query["Status"] = {"$ne": "Cancelled"}
    rows = list(col("sales_invoices").find(query, {"_id":0,"InvoiceNo":1,"InvoiceDate":1,"CustomerName":1,"CustomerGST":1,"PlaceOfSupply":1,"Items":1,"BillingType":1,"CreatedBy":1,"SubTotal":1,"CGST":1,"SGST":1,"IGST":1,"TotalAmount":1})
                .sort([("InvoiceDate", DESCENDING), ("Id", DESCENDING)]))
    
    # Process rows to extract HSN and Quantity from sales_items collection
    processed_rows = []
    for r in rows:
        row_data = {
            "InvoiceNo": r.get("InvoiceNo", ""),
            "InvoiceDate": r.get("InvoiceDate", ""),
            "CustomerName": r.get("CustomerName", ""),
            "CustomerGST": r.get("CustomerGST", ""),
            "PlaceOfSupply": r.get("PlaceOfSupply", ""),
            "HSN": "",
            "Quantity": 0,
            "BillingType": r.get("BillingType", ""),
            "CreatedBy": r.get("CreatedBy", ""),
            "SubTotal": r.get("SubTotal", 0),
            "CGST": r.get("CGST", 0),
            "SGST": r.get("SGST", 0),
            "IGST": r.get("IGST", 0),
            "TotalAmount": r.get("TotalAmount", 0)
        }
        
        # Get first item from sales_items collection
        item = col("sales_items").find_one({"InvoiceId": r.get("Id")}, {"_id": 0, "HSN": 1, "Qty": 1})
        if item:
            row_data["HSN"] = item.get("HSN", "")
            row_data["Quantity"] = to_float(item.get("Qty", 0), 0)
        
        processed_rows.append(row_data)
    
    totals = {"SubTotal":0,"CGST":0,"SGST":0,"IGST":0,"TotalAmount":0}
    for r in processed_rows:
        for k in totals:
            totals[k] += to_float(r.get(k),0)
    return JSONResponse(content={"data": processed_rows, "count": len(processed_rows), "totals": totals})

# ─────────────────────────────────────────────
#  BILLING — BACKUP (stub — data is in MongoDB)
# ─────────────────────────────────────────────
@app.post("/api/billing/backup")
async def billing_backup():
    return ok({"success": True, "message": "Data is stored in MongoDB Atlas — no local backup needed. Use MongoDB Atlas backup features.", "recentBackups": []})

@app.get("/api/billing/backups")
async def billing_backups():
    return JSONResponse(content=[])

@app.post("/api/billing/reset-sequences")
async def billing_reset_sequences():
    return ok({"message": "Sequences are auto-calculated from existing records in MongoDB.", "invoiceCount": 0, "quotationCount": 0})

# ─────────────────────────────────────────────
#  REPORTS (non-billing)
# ─────────────────────────────────────────────
@app.get("/api/reports/sales")
async def reports_sales(
    fr: Optional[str] = Query(None, alias="from"), to: Optional[str] = Query(None),
    type: Optional[str] = Query(None)
):
    return await billing_reports_sales(fr=fr, to=to, type=type)

# ─────────────────────────────────────────────
#  CLIENT-SIDE LOGGING  →  uses main logger
# ─────────────────────────────────────────────
# Reuse the top-level logger (already configured above with file + stdout)
_log = logging.getLogger("rio_erp_api")
# LOG_FILE exposed for /api/log/tail endpoint
LOG_FILE = _LOG_FILE  # None on Render, Path on Windows

class LogEntry(BaseModel):
    level:   str = "INFO"
    user:    str = "unknown"
    action:  str = ""
    detail:  str = ""
    page:    str = ""
    ts:      str = ""

@app.get("/api/log/where")
async def log_where():
    """Shows where the log file is (or tells you it's on Render stdout)."""
    import platform as _p
    return {
        "platform": _p.system(),
        "log_file": str(LOG_FILE) if LOG_FILE else None,
        "log_exists": LOG_FILE.exists() if LOG_FILE else False,
        "note": (
            f"Log file at: {LOG_FILE}" if LOG_FILE and LOG_FILE.exists()
            else "Running on Render/Linux — logs go to Render dashboard Logs tab, not a file."
        )
    }

@app.get("/api/log/tail")
async def log_tail(n: int = 100):
    """Return last n lines of the log file (Windows only; Render uses stdout)."""
    if not LOG_FILE or not LOG_FILE.exists():
        return {"lines": [], "note": "Log file not available on this platform. On Render, check the Logs tab in the dashboard."}
    try:
        lines = LOG_FILE.read_text(encoding="utf-8").splitlines()
        return {"lines": lines[-n:], "total": len(lines), "file": str(LOG_FILE)}
    except Exception as e:
        return {"lines": [], "error": str(e)}


# ─────────────────────────────────────────────
#  ATTENDANCE — matches PS1 v2.1 structure
#  Collection: att_records, att_staff
# ─────────────────────────────────────────────
@app.get("/api/attendance/ping")
async def att_ping():
    if not await ensure_db(): return JSONResponse(content={"ok": False}, status_code=503)
    return {"ok": True}

@app.get("/api/attendance/staff")
async def get_att_staff():
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    try:
        rows = list(col("att_staff").find({}, {"_id": 0}).sort("name", ASCENDING))
        return JSONResponse(content=rows)
    except Exception as e:
        return JSONResponse(content=[], status_code=500)

@app.post("/api/attendance/delete-employee")
async def delete_employee_attendance(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    name = b.get("name", "").strip()
    if not name: return err("Employee name required", 400)
    result = col("attendance").delete_many({"name": name})
    return ok({"success": True, "deleted": result.deleted_count})

@app.post("/api/attendance/staff")
async def post_att_staff(request: Request):
    staff = await request.json()
    if not isinstance(staff, list): return err("Expected array")
    if not await ensure_db(): return err("DB offline")
    try:
        col("att_staff").delete_many({})
        if staff:
            col("att_staff").insert_many(
                [{k:v for k,v in s.items()} for s in staff], ordered=False
            )
    except Exception as e:
        return err(str(e))
    return ok({"success": True})

# ── SALARY (part-time, calculated from attendance) ─────────────────────────
@app.post("/api/salary")
async def save_salary_record(request: Request):
    if not await ensure_db(): return err("DB offline")
    rec = await request.json()
    try:
        rec.pop("_id", None)
        rec["savedAt"] = datetime.utcnow().isoformat()
        rec["id"] = next_id("salary_records")
        col("salary_records").insert_one(rec)
        return ok({"success": True})
    except Exception as e:
        return err(str(e))

@app.get("/api/salary")
async def get_salary_records(
    date_from: Optional[str] = Query(None),
    date_to:   Optional[str] = Query(None),
):
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    query = {}
    if date_from or date_to:
        rng = {}
        if date_from: rng["$gte"] = date_from
        if date_to:   rng["$lte"] = date_to
        query["fromDate"] = rng
    rows = list(col("salary_records").find(query, {"_id": 0}).sort("savedAt", -1))
    return JSONResponse(content=rows)

# get_attendance: replaced by full version from attendance_api below
@app.post("/api/attendance/upsert")
async def att_upsert(request: Request):
    rec = await request.json()
    if not await ensure_db(): return err("DB offline")
    try:
        rec_id = rec.get("id")
        name   = rec.get("name","").strip()
        date   = rec.get("date","").strip()
        if not name or not date: return err("name and date required")
        # Remove MongoDB _id if present
        rec.pop("_id", None)
        col("att_records").replace_one({"name": name, "date": date}, rec, upsert=True)
        return ok({"success": True})
    except Exception as e:
        return err(str(e))

@app.get("/api/attendance/all")
async def att_get_all():
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    try:
        rows = list(col("att_records").find({}, {"_id": 0}).sort([("date", ASCENDING), ("name", ASCENDING)]))
        return JSONResponse(content=rows)
    except Exception as e:
        return JSONResponse(content=[], status_code=500)

@app.get("/api/attendance/search")
async def att_search(
    fr:   Optional[str] = Query(None, alias="from"),
    to:   Optional[str] = Query(None),
    name: Optional[str] = Query(None),
    jobType: Optional[str] = Query(None)
):
    if not await ensure_db(): return JSONResponse(content=[], status_code=503)
    try:
        query = {}
        if fr or to:
            query["date"] = {}
            if fr: query["date"]["$gte"] = fr
            if to: query["date"]["$lte"] = to
        if name:    query["name"]    = name
        if jobType: query["jobType"] = jobType
        rows = list(col("att_records").find(query, {"_id": 0}).sort([("date", ASCENDING), ("name", ASCENDING)]))
        return JSONResponse(content=rows)
    except Exception as e:
        return JSONResponse(content=[], status_code=500)

@app.delete("/api/attendance/delete")
async def att_delete(
    fr:   Optional[str] = Query(None, alias="from"),
    to:   Optional[str] = Query(None),
    name: Optional[str] = Query(None)
):
    if not await ensure_db(): return err("DB offline")
    try:
        query = {}
        if fr or to:
            query["date"] = {}
            if fr: query["date"]["$gte"] = fr
            if to: query["date"]["$lte"] = to
        if name: query["name"] = name
        result = col("att_records").delete_many(query)
        return ok({"deleted": result.deleted_count})
    except Exception as e:
        return err(str(e))

# upsert_attendance: replaced by attendance_api version below
_LOGIN_FAILS = {}

@app.post("/api/auth/login")
async def login(request: Request):
    if not await ensure_db():
        return JSONResponse(content={"ok": False, "error": "Database not connected. Please try again in a moment."}, status_code=503)
    b = await request.json()
    username = (b.get("username") or "").strip().lower()
    password = (b.get("password") or "").strip()
    if not username or not password:
        return err("Username and password required", 400)
    import time as _t
    _now = _t.time()
    _fl = _LOGIN_FAILS.get(username, [0, 0])
    if _fl[1] > _now:
        return err("Too many wrong attempts. Account locked for {} more minute(s). Try again later.".format(int((_fl[1]-_now)//60)+1), 429)
    user = _db["rio_users"].find_one({"username": username}, {"_id": 0})
    if not user or not verify_password(password, user["password"]):
        _fl = [(_fl[0] if _fl[1] == 0 or _fl[1] > _now - 900 else 0) + 1, 0]
        if _fl[0] >= 5:
            _fl = [0, _now + 600]
        _LOGIN_FAILS[username] = _fl
        return err("Invalid username or password", 401)
    _LOGIN_FAILS.pop(username, None)
    # Accept any role — built-in or custom roles created in User Management
    role = user.get("role", "guest") or "guest"
    scope = user.get("scope", "all")
    # Generate a session token and store it so protected endpoints can verify
    token = secrets.token_hex(32)
    _db["rio_users"].update_one(
        {"username": username},
        {"$set": {"session_token": token}}
    )
    mobile_access = bool(user.get("mobile_access", False))
    # If login is from mobile app, block users without mobile_access
    source = (b.get("source") or "web").strip().lower()
    if source == "mobile" and not mobile_access and role != "admin":
        return err("Mobile access not enabled for this account. Please contact your administrator.", 403)

    # Record this login in the audit log - IP, OS/browser (there's no way
    # to get a real "machine name"/hostname from a browser, this is the
    # closest actual equivalent), and an approximate city from IP
    # geolocation. Wrapped in try/except so a logging failure never blocks
    # an otherwise-successful login.
    try:
        client_ip = get_client_ip(request)
        ua_info = parse_user_agent(request.headers.get("user-agent", ""))
        geo = await get_ip_geolocation(client_ip)
        col("rio_login_logs").insert_one({
            "Id": next_id("rio_login_logs"),
            "Username": username,
            "Role": role,
            "LoginTime": datetime.utcnow().isoformat(),
            "IP": client_ip,
            "OS": ua_info["os"],
            "Browser": ua_info["browser"],
            "City": geo["city"],
            "Region": geo["region"],
            "Country": geo["country"],
            "Source": source,
        })
    except Exception as e:
        logger.warning(f"Login logging failed (non-fatal): {e}")

    return JSONResponse(content={
        "ok": True,
        "username": user["username"],
        "name": user.get("name", username),
        "role": role,
        "scope": scope,
        "token": token,
        "mobile_access": mobile_access
    })

@app.get("/api/billing/users")
@app.get("/api/auth/users")
async def get_users():
    if not await ensure_db():
        return JSONResponse(content={"error": "Database not connected"}, status_code=503)
    # Always read from master DB regardless of company context
    users = list(_db["rio_users"].find({}, {"_id": 0, "password": 0, "session_token": 0}))
    return JSONResponse(content=users)

@app.post("/api/auth/users")
async def create_user(request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    b = await request.json()
    username = (b.get("username") or "").strip().lower()
    password = (b.get("password") or "").strip()
    role     = (b.get("role") or "expense").strip()
    name     = (b.get("name") or username).strip()
    if not username or not password:
        return err("Username and password required")
    # Accept any role — including custom roles created in User Management
    if not role:
        role = "guest"
    if col("rio_users").find_one({"username": username}):
        return err("Username already exists")
    scope = (b.get("scope") or "all").strip()
    if scope not in {"all", "own"}: scope = "all"
    mobile_access_flag = bool(b.get("mobile_access", False))
    col("rio_users").insert_one({
        "username": username,
        "password": hash_password(password),
        "role": role,
        "name": name,
        "scope": scope,
        "mobile_access": mobile_access_flag
    })
    return ok({"ok": True})

@app.put("/api/auth/users/{username}")
async def update_user(username: str, request: Request):
    b = await request.json()
    if _enforce_admin():
        if not await ensure_db(): return err("Database not connected", 503)
        tok = _bearer_token(request)
        me = _db["rio_users"].find_one({"session_token": tok}, {"_id": 0}) if tok else None
        if not me:
            return err("Login required - please log out and log in again.", 401)
        if (me.get("role") or "").lower() != "admin":
            if (me.get("username") or "") != username.strip().lower():
                return err("Admin access is required for this action.", 403)
            # ordinary users may only change their own password (used by the first-login password change)
            b = {"password": b.get("password")} if b.get("password") else {}
    update = {}
    if b.get("password"): update["password"] = hash_password(b["password"])
    if b.get("role"):     update["role"]     = b["role"]
    if b.get("name"):     update["name"]     = b["name"]
    if b.get("scope") in {"all","own"}: update["scope"] = b["scope"]
    if "mobile_access" in b: update["mobile_access"] = bool(b["mobile_access"])
    if not update: return ok()
    col("rio_users").update_one({"username": username}, {"$set": update})
    return ok()

@app.delete("/api/auth/users/{username}")
async def delete_user(username: str, request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if username == "admin":
        return err("Cannot delete admin user")
    col("rio_users").delete_one({"username": username})
    return ok()


# ══════════════════════════════════════════════════════════════
# MOBILE — quotation toggle, split-up CRUD
# ══════════════════════════════════════════════════════════════

@app.patch("/api/quotations/{qid}/mobile-toggle")
async def mobile_toggle_quotation(qid: int):
    """Toggle mobile_visible flag on a quotation."""
    if not await ensure_db(): return err("Database not connected", 503)
    q = col("quotations").find_one({"Id": qid}, {"_id": 0, "mobile_visible": 1})
    if q is None: return err("Quotation not found", 404)      # a quotation without the flag comes back as {} - still found
    new_val = not bool(q.get("mobile_visible", False))
    col("quotations").update_one({"Id": qid}, {"$set": {"mobile_visible": new_val}})
    return JSONResponse(content={"ok": True, "mobile_visible": new_val})

@app.get("/api/mobile/splitups")
async def get_mobile_splitups(
    user: Optional[str] = Query(None),
    role: Optional[str] = Query(None),
    limit: int = Query(100)
):
    """List split-ups. Admin sees all; others see only their own."""
    if not await ensure_db(): return err("Database not connected", 503)
    query = {}
    if role != "admin" and user:
        query["createdBy"] = user
    rows = list(col("mobile_splitups").find(query, {"_id": 0})
                .sort("createdAt", DESCENDING).limit(limit))
    return JSONResponse(content={"data": rows, "total": len(rows)})

@app.post("/api/mobile/splitups")
async def post_mobile_splitup(request: Request):
    """Save a new split-up calculation."""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    from datetime import datetime, timezone, timedelta
    now = datetime.now(timezone.utc)
    doc = {
        "size":        b.get("size", ""),
        "billingType": b.get("billingType", "GST"),
        "qty":         int(b.get("qty", 0)),
        "gstQty":      int(b.get("gstQty", 0)),
        "nonGstQty":   int(b.get("nonGstQty", 0)),
        "rate":        float(b.get("rate", 0)),
        "gstRate":     float(b.get("gstRate", 18)),
        "gstAmount":   float(b.get("gstAmount", 0)),
        "gstValue":    float(b.get("gstValue", 0)),
        "gstTotal":    float(b.get("gstTotal", 0)),
        "nonGstAmount":float(b.get("nonGstAmount", 0)),
        "nonGstTotal": float(b.get("nonGstTotal", 0)),
        "grandTotal":  float(b.get("grandTotal", 0)),
        "createdBy":   b.get("createdBy", ""),
        "customerName": b.get("customerName", ""),
    }
    # Belt-and-braces dedup: an identical calculation from the same user
    # within the last 15s is a double-fire (double tap / duplicate event),
    # not a new entry — return the already-saved record instead of inserting.
    cutoff = (now - timedelta(seconds=15)).isoformat()
    dup = col("mobile_splitups").find_one(
        {**doc, "createdAt": {"$gte": cutoff}}, {"Id": 1, "_id": 0}
    )
    if dup:
        return JSONResponse(content={"ok": True, "Id": dup.get("Id"), "deduped": True})
    last = col("mobile_splitups").find_one({}, {"Id": 1, "_id": 0}, sort=[("Id", DESCENDING)])
    new_id = (last["Id"] if last and "Id" in last else 0) + 1
    doc["Id"] = new_id
    doc["createdAt"] = now.isoformat()
    col("mobile_splitups").insert_one(doc)
    return JSONResponse(content={"ok": True, "Id": new_id})

@app.delete("/api/mobile/splitups/{split_id}")
async def delete_mobile_splitup(split_id: int):
    """Delete a split-up record."""
    if not await ensure_db(): return err("Database not connected", 503)
    r = col("mobile_splitups").delete_one({"Id": split_id})
    if r.deleted_count == 0: return err("Split-up not found", 404)
    return JSONResponse(content={"ok": True})


# ══════════════════════════════════════════════════════════════
# CUSTOM ROLES — stored in MongoDB so all machines share them
# ══════════════════════════════════════════════════════════════

@app.get("/api/sizes")
async def get_sizes(company: str = "rio"):
    """Return the sizes list for a company. Stored in MongoDB sizes_list collection
    (one document per company); falls back to a legacy shared doc, then to defaults."""
    if not await ensure_db(): return err("Database not connected", 503)
    company = (company or "rio").lower()
    stored = col("sizes_list").find_one({"company": company}, {"_id": 0})
    if stored and stored.get("sizes"):
        return JSONResponse(content={"sizes": stored["sizes"]})
    # Legacy shared doc (pre-company-scoping) — use once, then let POST re-save per company
    legacy = col("sizes_list").find_one({"type": "main"}, {"_id": 0})
    if legacy and legacy.get("sizes"):
        return JSONResponse(content={"sizes": legacy["sizes"]})
    # Return hardcoded defaults
    defaults = [
        "16x6 Inches","18x6 Inches","12x18 Inches","12x12 Inches",
        "16x16 Inches","24x18 Inches","24x12 Inches","24x24 Inches",
        "36x12 Inches","36x24 Inches","48x4 Inches","Others"
    ]
    return JSONResponse(content={"sizes": defaults})

@app.post("/api/sizes")
async def save_sizes(request: Request):
    """Persist the full sizes list for a company to MongoDB, so every device
    (desktop and mobile) reads the same list via GET /api/sizes?company=..."""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    company = (b.get("company") or "rio").lower()
    sizes = b.get("sizes")
    if not isinstance(sizes, list):
        return err("sizes must be a list")
    col("sizes_list").update_one(
        {"company": company},
        {"$set": {"company": company, "sizes": sizes, "UpdatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}},
        upsert=True
    )
    return JSONResponse(content={"success": True, "count": len(sizes)})

@app.post("/api/sizes/rename")
async def rename_size(request: Request):
    """Cascade a size rename across all sales records, invoice items, and quotation items."""
    b = await request.json()
    old_name = (b.get("oldName") or "").strip()
    new_name = (b.get("newName") or "").strip()
    if not old_name or not new_name or old_name == new_name:
        return err("oldName and newName required and must differ")
    results = {}
    # Sales records: Size1, Size2 and Size3 fields
    r1 = col("sales_records").update_many({"Size1": old_name}, {"$set": {"Size1": new_name}})
    r2 = col("sales_records").update_many({"Size2": old_name}, {"$set": {"Size2": new_name}})
    r2b = col("sales_records").update_many({"Size3": old_name}, {"$set": {"Size3": new_name}})
    results["sales"] = r1.modified_count + r2.modified_count + r2b.modified_count
    # Invoice line items: SizeNotes field
    r3 = col("sales_items").update_many({"SizeNotes": old_name}, {"$set": {"SizeNotes": new_name}})
    results["invoice_items"] = r3.modified_count
    # Quotation line items: SizeNotes field
    r4 = col("quotation_items").update_many({"SizeNotes": old_name}, {"$set": {"SizeNotes": new_name}})
    results["quotation_items"] = r4.modified_count
    logger.info(f"Size rename '{old_name}' → '{new_name}': {results}")
    return ok({"renamed": results})

@app.post("/api/billing/invoices/{inv_id}/sync-from-sales")
async def sync_invoice_from_sales(inv_id: int):
    """Fully sync an invoice from its linked sales record — rebuilds all items and recalculates totals."""
    if not await ensure_db(): return err("Database not connected", 503)
    inv = col("sales_invoices").find_one({"Id": inv_id}, {"_id": 0})
    if not inv: return err("Invoice not found", 404)
    if inv.get("Status") == "Cancelled": return err("This invoice is cancelled and cannot be updated.", 409)
    inv_no = inv.get("InvoiceNo", "")
    if not inv_no: return err("Invoice has no InvoiceNo", 400)

    # Find the linked sales record
    sale = col("sales_records").find_one({"InvoiceId": inv_id}, {"_id": 0}) or col("sales_records").find_one({"InvoiceNo": inv_no}, {"_id": 0})
    if not sale: return err(f"No sales record linked to invoice {inv_no}", 404)

    # Determine billing type
    is_gst = sale.get("BillingType", "") == "With Bill"
    billing_type_str = "GST"  # default — overridden below with IGST if needed

    # Product lookup: the catalog is the "products" collection (the old per-ERP name is tried last)
    def _find_product(pid, pname):
        for cname in ("products", "rio_products"):
            try:
                c = col(cname)
                if pid not in (None, ""):
                    vals = [pid, str(pid)]
                    if str(pid).strip().lstrip("-").isdigit(): vals.append(int(str(pid).strip()))
                    for v in vals:
                        p = c.find_one({"Id": v}, {"_id": 0})
                        if p: return p
                key = (pname or "").strip()
                if key:
                    p = c.find_one({"$or": [{"Name": key}, {"PrintName": key}, {"name": key}]}, {"_id": 0})
                    if p: return p
                    rx = {"$regex": "^" + re.escape(key) + "$", "$options": "i"}
                    p = c.find_one({"$or": [{"Name": rx}, {"PrintName": rx}]}, {"_id": 0})
                    if p: return p
            except Exception:
                pass
        return None

    # HSN the invoice already had (kept when the catalog has none)
    old_hsn = {}
    for _o in col("sales_items").find({"InvoiceId": inv_id}, {"_id": 0, "ProductName": 1, "HSN": 1}):
        if (_o.get("HSN") or "").strip():
            old_hsn[(_o.get("ProductName") or "").strip().lower()] = _o["HSN"].strip()

    # The sale's product rows: the new "Items" list (each row has its own product / HSN / GST rate),
    # or the old fixed Size1-3 / Qty1-3 / Rate1-3 fields
    default_name = sale.get("ProductSize") or sale.get("Category") or ""
    src = []
    if isinstance(sale.get("Items"), list) and sale["Items"]:
        for it_ in sale["Items"]:
            src.append({"pid": it_.get("ProductId") or sale.get("ProductId"), "name": it_.get("ProductName") or "",
                        "hsn": (it_.get("HSN") or "").strip(), "size": it_.get("Size") or "",
                        "qty": to_float(it_.get("Qty"), 0), "rate": to_float(it_.get("Rate"), 0), "gst": to_float(it_.get("GSTRate"), 0)})
    else:
        rainbow = bool(sale.get("ProductId2"))
        for i_ in (1, 2, 3):
            src.append({"pid": sale.get("ProductId2") if (i_ == 2 and rainbow) else sale.get("ProductId"), "name": "", "hsn": "",
                        "size": sale.get("Size%d" % i_, "") or "", "qty": to_float(sale.get("Qty%d" % i_), 0),
                        "rate": to_float(sale.get("Rate%d" % i_), 0), "gst": to_float(sale.get("GSTRate%d" % i_), 0)})

    # Build line items - same logic as generateInvoiceFromSales
    items = []
    sno = 1
    for s_ in src:
        if not (s_["qty"] > 0 and s_["rate"] > 0):
            continue
        prod = _find_product(s_["pid"], s_["name"] or default_name) or {}
        pname = s_["name"] or prod.get("Name") or prod.get("name") or default_name
        hsn = s_["hsn"] or str(prod.get("HSN") or prod.get("hsn") or "").strip() or old_hsn.get((pname or "").strip().lower(), "")
        gst_rate = s_["gst"] if s_["gst"] > 0 else to_float(prod.get("GSTRate") or prod.get("gstrate"), 18.0)
        taxv = round(s_["qty"] * s_["rate"], 2)
        items.append({"SNo": sno, "ProductName": pname, "HSN": hsn,
                      "Qty": s_["qty"], "Rate": s_["rate"], "TaxableValue": taxv,
                      "GSTRate": gst_rate, "Total": taxv, "SizeNotes": s_["size"]})
        sno += 1

    # Packing & Forwarding line
    pf_amt   = to_float(sale.get("PFAmt"), 0)
    pf_gst   = to_float(sale.get("PFGst"), 0)
    pf_total = to_float(sale.get("PFTotal"), 0)
    if pf_amt > 0:
        pf_taxable = pf_amt
        items.append({"SNo": sno, "ProductName": "Packing and Forwarding", "HSN": "",
                      "Qty": 1, "Rate": pf_amt, "TaxableValue": pf_taxable,
                      "GSTRate": pf_gst, "Total": pf_total if pf_total > 0 else pf_taxable,
                      "SizeNotes": ""})
        sno += 1

    if not items:
        return err("Sales record has no line items (Qty/Rate missing)")

    # Look up customer state for IGST vs CGST/SGST
    cust_state = "Tamil Nadu"; cust_state_code = "33"; cust_id = inv.get("CustomerId", 0)
    cust_doc = shared_col("rio_clients").find_one({"ClientName": (_name_regex(sale.get("Customer", "")) or sale.get("Customer", ""))}, {"_id": 0})
    if cust_doc:
        cust_state      = cust_doc.get("State")     or "Tamil Nadu"
        cust_state_code = cust_doc.get("StateCode") or "33"
        cust_id         = cust_doc.get("Id", cust_id)
    is_same_state = not cust_state or "tamil" in cust_state.lower()

    # Calculate totals per item GSTRate
    sub_total = round(sum(it["TaxableValue"] for it in items), 2)
    cgst = sgst = igst = 0.0
    if is_gst:
        for it in items:
            tax_amt = round(it["TaxableValue"] * it["GSTRate"] / 100, 2)
            if is_same_state:
                cgst += round(tax_amt / 2, 2); sgst += round(tax_amt / 2, 2)
            else:
                igst += tax_amt
        cgst = round(cgst, 2); sgst = round(sgst, 2); igst = round(igst, 2)
        billing_type_str = "GST" if is_same_state else "IGST"
    else:
        billing_type_str = "NON-GST"

    grand = round(sub_total + cgst + sgst + igst)

    # Rebuild sales_items
    col("sales_items").delete_many({"InvoiceId": inv_id})
    for it in items:
        col("sales_items").insert_one({
            "InvoiceId": inv_id,
            "SNo": it["SNo"], "ProductName": it["ProductName"], "HSN": it["HSN"],
            "Qty": it["Qty"], "Rate": it["Rate"], "TaxableValue": it["TaxableValue"],
            "GSTRate": it["GSTRate"], "Total": it["Total"], "SizeNotes": it["SizeNotes"]
        })

    # Update invoice header
    update = {
        "CustomerName":      sale.get("Customer", inv.get("CustomerName", "")),
        "CustomerId":        cust_id,
        "CustomerGST":       cust_doc.get("GSTNo", "") if cust_doc else inv.get("CustomerGST", ""),
        "BillingType":       billing_type_str,
        "PlaceOfSupply":     cust_state,
        "PlaceOfSupplyCode": cust_state_code,
        "SubTotal":          sub_total,
        "CGST":              cgst, "SGST": sgst, "IGST": igst,
        "TotalAmount":       grand,
        "PFDesc":            sale.get("PFDesc", ""),
        "PFAmt":             pf_amt, "PFGst": pf_gst, "PFTotal": pf_total,
        "PaymentTerms":      "NEFT" if is_gst else "Cash",
    }
    col("sales_invoices").update_one({"Id": inv_id}, {"$set": update})
    logger.info(f"Full sync: Invoice {inv_no} rebuilt from sales SNo={sale.get('SNo')} — {len(items)} items, Total={grand}")
    return ok({"synced": True, "invoiceNo": inv_no, "items": len(items), "total": grand,
               "billingType": billing_type_str, "CGST": cgst, "SGST": sgst, "IGST": igst})

@app.get("/api/roles")
async def get_roles():
    if not await ensure_db():
        return JSONResponse(content=[], status_code=503)
    roles = list(col("rio_custom_roles").find({}, {"_id": 0}))
    return JSONResponse(content=roles)

@app.post("/api/roles")
async def save_role(request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    role_id = (b.get("id") or "").strip()
    if not role_id: return err("role id required")
    col("rio_custom_roles").update_one(
        {"id": role_id},
        {"$set": b},
        upsert=True
    )
    return ok({"ok": True})

@app.delete("/api/roles/{role_id}")
async def delete_role(role_id: str, request: Request):
    _g = await admin_guard(request)
    if _g: return _g
    if not await ensure_db(): return err("Database not connected", 503)
    col("rio_custom_roles").delete_one({"id": role_id})
    return ok()

# ══════════════════════════════════════════════════════════════
# ATTENDANCE TRACKER — routes on /api/attendance/*
# ══════════════════════════════════════════════════════════════

SHIFT_START = 9  * 60   # 09:00 in minutes
SHIFT_END   = 20 * 60   # 20:00 in minutes
MAX_OUT     = 26 * 60   # safety cap

# ── Calculation helpers ───────────────────────────────────────────────────────
DAY_NAMES = ["Sunday","Monday","Tuesday","Wednesday","Thursday","Friday","Saturday"]

def to_mins(t: str) -> int:
    if not t or ":" not in t:
        return 0
    parts = t.split(":")
    return int(parts[0]) * 60 + int(parts[1])

def get_day_name(ds: str) -> str:
    """Return weekday name for a YYYY-MM-DD date string."""
    try:
        parts = ds.split("-")
        if len(parts[0]) == 4:
            dt = date(int(parts[0]), int(parts[1]), int(parts[2]))
        else:
            dt = date(int(parts[2]), int(parts[1]), int(parts[0]))
        return DAY_NAMES[(dt.weekday() + 1) % 7]
    except Exception:
        return "?"

def norm_date(d: str) -> str:
    """Normalize to YYYY-MM-DD."""
    d = d.strip().replace("/", "-").replace("\\", "-")
    parts = d.split("-")
    if len(parts) != 3:
        return d
    if len(parts[0]) == 4:
        return f"{parts[0]}-{parts[1].zfill(2)}-{parts[2].zfill(2)}"
    return f"{parts[2]}-{parts[1].zfill(2)}-{parts[0].zfill(2)}"

LEGACY_SHIFT = {"start": SHIFT_START, "end": SHIFT_END, "grace": 0}

def week_monday(ds: str) -> str:
    """Monday (YYYY-MM-DD) of the Mon-Sun week containing the given date."""
    d = norm_date(ds)
    y, m, dd = [int(x) for x in d.split("-")]
    dt = date(y, m, dd)
    return (dt - timedelta(days=dt.weekday())).isoformat()

def norm_hhmm(t):
    """'9:5' / '09:05' -> '09:05'; anything invalid -> None."""
    mt = re.match(r"^(\d{1,2}):(\d{2})$", (t or "").strip())
    if not mt: return None
    h, mi = int(mt.group(1)), int(mt.group(2))
    if h > 23 or mi > 59: return None
    return f"{h:02d}:{mi:02d}"

def resolve_shift(staff_doc, ds: str) -> dict:
    """The shift that applied to this employee on this date: the latest history
    entry whose effective-from week start is on or before the date. Employees with
    no assignment (or no entry yet for that date) keep the legacy 09:00-20:00,
    no-grace behaviour, so nothing changes until a shift is actually assigned."""
    if not staff_doc: return dict(LEGACY_SHIFT)
    d = norm_date(ds)
    best = None
    for h in (staff_doc.get("shifts") or []):
        f = h.get("from") or ""
        if f <= d and (best is None or f >= (best.get("from") or "")):
            best = h
    if not best: return dict(LEGACY_SHIFT)
    try:
        return {"start": to_mins(best["start"]), "end": to_mins(best["end"]), "grace": int(best.get("grace") or 0)}
    except Exception:
        return dict(LEGACY_SHIFT)

def build_shift_history(existing, eff_from, start, end, grace) -> list:
    """Add/replace the entry for one effective week; earlier entries are untouched."""
    hist = [h for h in (existing or []) if h.get("from") != eff_from]
    hist.append({"from": eff_from, "start": start, "end": end, "grace": int(grace)})
    hist.sort(key=lambda h: h.get("from", ""))
    return hist

def calc(in_t: str, out_t: str, ds: str, rec_type: str, job_type: str = "fulltime", perm_mins: int = 0, shift: dict = None) -> dict:
    """Replicate PowerShell Calc() function, now relative to the employee's assigned shift.
    Late = minutes after (shift start + grace) [only the time PAST the grace counts]
           + minutes left before shift end. Extra = time before shift start + time after shift end."""
    sh = shift or LEGACY_SHIFT
    s_start, s_end, grace = sh["start"], sh["end"], sh.get("grace", 0)
    if rec_type == "holiday":
        return {"totalWorked": 0, "extraHrs": 0, "lateHrs": 0, "status": "holiday"}
    if rec_type == "sunday-off":
        return {"totalWorked": 0, "extraHrs": 0, "lateHrs": 0, "status": "sunday"}
    if job_type == "parttime" and (not in_t or not out_t):
        return {"totalWorked": 0, "extraHrs": 0, "lateHrs": 0, "status": "absent"}
    if rec_type == "absent" or (not in_t and not out_t):
        return {"totalWorked": 0, "extraHrs": 0, "lateHrs": 0, "status": "absent"}
    if not in_t or not out_t:
        return {"totalWorked": 0, "extraHrs": 0, "lateHrs": 0, "status": "absent"}

    in_m  = to_mins(in_t)
    out_m = to_mins(out_t)
    if out_m <= in_m:
        out_m += 1440
    cap = min(out_m, MAX_OUT)
    tw  = cap - in_m

    if job_type == "parttime":
        st = "sunday" if get_day_name(ds) == "Sunday" else "ok"
        return {"totalWorked": max(0, tw - perm_mins), "extraHrs": 0, "lateHrs": 0, "status": st, "permMins": perm_mins}

    if get_day_name(ds) == "Sunday":
        tw_net = max(0, tw - perm_mins)
        return {"totalWorked": tw_net, "extraHrs": tw_net, "lateHrs": 0, "status": "sunday", "permMins": perm_mins}

    eh = max(0, s_start - in_m) + max(0, cap - s_end)
    la = max(0, in_m - (s_start + grace))
    lv = max(0, s_end - out_m) if out_m < s_end else 0
    lh = la + lv
    if in_m < s_start:
        st = "early"
    elif in_m > s_start + grace:
        st = "late"
    else:
        st = "ok"
    tw_net = max(0, tw - perm_mins)
    return {"totalWorked": tw_net, "extraHrs": eh, "lateHrs": lh, "status": st, "permMins": perm_mins}

def rec_to_doc(r: dict) -> dict:
    """Strip MongoDB _id before returning to client."""
    r.pop("_id", None)
    return r

# ── Ping ──────────────────────────────────────────────────────────────────────
# /api/attendance/ping is already defined above — skipping duplicate

# ── Employees list ────────────────────────────────────────────────────────────
@app.get("/api/attendance/employees")
async def get_employees():
    if not await ensure_db():
        return JSONResponse(content=[], status_code=503)
    names = col("attendance").distinct("name")
    return JSONResponse(content=sorted(names))

# ── Get records ───────────────────────────────────────────────────────────────
@app.get("/api/attendance")
async def get_attendance(
    name:     Optional[str] = Query(None),
    job_type: Optional[str] = Query(None),
    date_from:Optional[str] = Query(None),
    date_to:  Optional[str] = Query(None),
):
    if not await ensure_db():
        return JSONResponse(content=[], status_code=503)

    query = {}
    if name:      query["name"] = name
    if job_type:  query["jobType"] = job_type

    rows = list(col("attendance").find(query, {"_id": 0}).sort([("date", ASCENDING), ("name", ASCENDING)]))

    # Date range filter in Python (dates stored as YYYY-MM-DD strings)
    if date_from or date_to:
        filtered = []
        for r in rows:
            rd = r.get("date", "")
            try:
                p = rd.split("-")
                if len(p[0]) == 4:
                    rdate = date(int(p[0]), int(p[1]), int(p[2]))
                else:
                    rdate = date(int(p[2]), int(p[1]), int(p[0]))
                if date_from:
                    df = date_from.split("-")
                    if rdate < date(int(df[0]), int(df[1]), int(df[2])):
                        continue
                if date_to:
                    dt = date_to.split("-")
                    if rdate > date(int(dt[0]), int(dt[1]), int(dt[2])):
                        continue
                filtered.append(r)
            except Exception:
                filtered.append(r)
        rows = filtered

    return JSONResponse(content=rows)

# ── Upsert (add or update) ────────────────────────────────────────────────────
@app.post("/api/attendance")
async def upsert_attendance(request: Request):
    if not await ensure_db():
        return err("Database not connected", 503)
    b = await request.json()

    name     = (b.get("name") or "").strip()
    date_str = norm_date((b.get("date") or "").strip())
    rec_type = (b.get("type") or "work").strip().lower()
    job_type = (b.get("jobType") or "fulltime").strip().lower()
    in_t      = (b.get("inTime") or "").strip()
    out_t     = (b.get("outTime") or "").strip()
    perm_mins = int(b.get("permMins") or 0)

    if not name:      return err("name is required")
    if not date_str:  return err("date is required")

    # Recalculate
    shift = resolve_shift(col("att_staff").find_one({"name": name}, {"_id": 0}), date_str)
    c = calc(in_t, out_t, date_str, rec_type, job_type, perm_mins, shift)

    doc = {
        "name":        name,
        "date":        date_str,
        "type":        rec_type,
        "jobType":     job_type,
        "inTime":      in_t  if rec_type == "work" else "",
        "outTime":     out_t if rec_type == "work" else "",
        "permMins":    perm_mins,
        "totalWorked": c["totalWorked"],
        "extraHrs":    c["extraHrs"],
        "lateHrs":     c["lateHrs"],
        "status":      c["status"],
    }

    col("attendance").update_one(
        {"name": name, "date": date_str},
        {"$set": doc},
        upsert=True
    )
    return ok({"record": doc})

# ── Bulk upsert (CSV import) ──────────────────────────────────────────────────
@app.post("/api/attendance/bulk")
async def bulk_upsert(request: Request):
    if not await ensure_db():
        return err("Database not connected", 503)
    b    = await request.json()
    rows = b if isinstance(b, list) else b.get("records", [])
    imported = 0
    skipped  = 0
    staff_map = {x.get("name"): x for x in col("att_staff").find({}, {"_id": 0})}
    for row in rows:
        name     = (row.get("name") or "").strip()
        date_str = norm_date((row.get("date") or "").strip())
        if not name or not date_str:
            skipped += 1
            continue
        rec_type = (row.get("type") or "work").strip().lower()
        job_type = (row.get("jobType") or "fulltime").strip().lower()
        in_t     = (row.get("inTime") or "").strip()
        out_t    = (row.get("outTime") or "").strip()
        perm_mins_row = int(row.get("permMins") or 0)
        c = calc(in_t, out_t, date_str, rec_type, job_type, perm_mins_row, resolve_shift(staff_map.get(name), date_str))
        doc = {
            "name":        name,
            "date":        date_str,
            "type":        rec_type,
            "jobType":     job_type,
            "inTime":      in_t  if rec_type == "work" else "",
            "outTime":     out_t if rec_type == "work" else "",
            "permMins":    perm_mins_row,
            "totalWorked": c["totalWorked"],
            "extraHrs":    c["extraHrs"],
            "lateHrs":     c["lateHrs"],
            "status":      c["status"],
        }
        col("attendance").update_one({"name": name, "date": date_str}, {"$set": doc}, upsert=True)
        imported += 1
    return ok({"imported": imported, "skipped": skipped})

# ── Assign shifts (full-time only; effective from a week, never touches earlier weeks) ──
@app.post("/api/attendance/shift-assign")
async def att_shift_assign(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    from_raw = (b.get("from") or "").strip()
    items = b.get("assignments") or []
    if not from_raw: return err("'from' is required ('start' or a date)")
    try:
        eff_from = "1900-01-01" if from_raw == "start" else week_monday(from_raw)
    except Exception:
        return err("Invalid 'from' date")
    assigned, recalculated, errors = 0, 0, []
    for it in items:
        name = (it.get("name") or "").strip()
        if not name: continue
        jt = (it.get("jobType") or "").strip().lower()
        if jt not in ("", "fulltime", "parttime"):
            errors.append(f"{name}: invalid job type"); continue
        existing = col("att_staff").find_one({"name": name}, {"_id": 0}) or {}
        eff_type = jt or existing.get("jobType") or "fulltime"
        update = {"name": name}
        if jt: update["jobType"] = jt
        shift_changed = False
        if it.get("start") or it.get("end"):
            s, e = norm_hhmm(it.get("start")), norm_hhmm(it.get("end"))
            if eff_type == "parttime":
                errors.append(f"{name}: shifts apply to full-time employees only")
            elif not s or not e or to_mins(e) <= to_mins(s):
                errors.append(f"{name}: shift end must be after start (same-day shifts only)")
            else:
                try:
                    g = it.get("grace")
                    grace = 15 if g in (None, "") else max(0, min(120, int(g)))
                except Exception:
                    grace = 15
                update["shifts"] = build_shift_history(existing.get("shifts"), eff_from, s, e, grace)
                shift_changed = True
        if len(update) == 1: continue
        col("att_staff").update_one({"name": name}, {"$set": update}, upsert=True)
        assigned += 1
        if shift_changed:
            doc = {**existing, **update}
            q = {"name": name} if eff_from == "1900-01-01" else {"name": name, "date": {"$gte": eff_from}}
            for r in list(col("attendance").find(q, {"_id": 0})):
                c = calc(r.get("inTime",""), r.get("outTime",""), r.get("date",""), r.get("type","work"),
                         r.get("jobType","fulltime"), int(r.get("permMins") or 0), resolve_shift(doc, r.get("date","")))
                col("attendance").update_one(
                    {"name": r["name"], "date": r["date"]},
                    {"$set": {"totalWorked": c["totalWorked"], "extraHrs": c["extraHrs"], "lateHrs": c["lateHrs"], "status": c["status"]}}
                )
                recalculated += 1
    return ok({"success": True, "assigned": assigned, "recalculated": recalculated, "errors": errors, "effectiveFrom": eff_from})

# ── Recalculate all ───────────────────────────────────────────────────────────
@app.post("/api/attendance/recalculate")
async def recalculate_all():
    if not await ensure_db():
        return err("Database not connected", 503)
    rows  = list(col("attendance").find({}, {"_id": 0}))
    staff_map = {x.get("name"): x for x in col("att_staff").find({}, {"_id": 0})}
    count = 0
    for r in rows:
        c = calc(r.get("inTime",""), r.get("outTime",""), r.get("date",""), r.get("type","work"), r.get("jobType","fulltime"), int(r.get("permMins") or 0), resolve_shift(staff_map.get(r.get("name")), r.get("date","")))
        col("attendance").update_one(
            {"name": r["name"], "date": r["date"]},
            {"$set": {"totalWorked": c["totalWorked"], "extraHrs": c["extraHrs"], "lateHrs": c["lateHrs"], "status": c["status"], "permMins": int(r.get("permMins") or 0)}}
        )
        count += 1
    return ok({"recalculated": count})

# ── Delete records ────────────────────────────────────────────────────────────
@app.delete("/api/attendance")
async def delete_attendance(
    name:      Optional[str] = Query(None),
    date_from: Optional[str] = Query(None),
    date_to:   Optional[str] = Query(None),
):
    if not await ensure_db():
        return err("Database not connected", 503)

    # If no filters at all — delete EVERYTHING in the collection
    if not name and not date_from and not date_to:
        result = col("attendance").delete_many({})
        return ok({"deleted": result.deleted_count})

    # Filtered delete — build query
    query = {}
    if name: query["name"] = name
    rows = list(col("attendance").find(query, {"_id": 1, "date": 1}))

    ids_to_delete = []
    for r in rows:
        rd = r.get("date", "")
        try:
            p = rd.split("-")
            if len(p[0]) == 4:
                rdate = date(int(p[0]), int(p[1]), int(p[2]))
            else:
                rdate = date(int(p[2]), int(p[1]), int(p[0]))
            if date_from:
                df = date_from.split("-")
                if rdate < date(int(df[0]), int(df[1]), int(df[2])):
                    continue
            if date_to:
                dt = date_to.split("-")
                if rdate > date(int(dt[0]), int(dt[1]), int(dt[2])):
                    continue
            ids_to_delete.append(r["_id"])
        except Exception:
            ids_to_delete.append(r["_id"])  # include undated records

    if ids_to_delete:
        result = col("attendance").delete_many({"_id": {"$in": ids_to_delete}})
        deleted = result.deleted_count
    else:
        deleted = 0

    return ok({"deleted": deleted})

# ── Delete ALL records (both collections) ────────────────────────────────────
@app.delete("/api/attendance/all")
async def delete_all_attendance():
    if not await ensure_db():
        return err("Database not connected", 503)
    try:
        r1 = col("attendance").delete_many({})
        r2 = col("att_records").delete_many({})
        return ok({"deleted": r1.deleted_count + r2.deleted_count,
                   "attendance": r1.deleted_count,
                   "att_records": r2.deleted_count})
    except Exception as e:
        return err(str(e))

# ── Delete single record by name+date ─────────────────────────────────────────

@app.get("/api/company")
async def get_company():
    # Uses col() which auto-routes to Rio or Rainbow DB
    record = col("company_details").find_one({}, {"_id": 0})
    return record or {}

@app.post("/api/company")
async def save_company(request: Request):
    data = await request.json()
    data.pop("_id", None)
    # Save only the specific section to avoid overwriting other sections
    section = data.pop("section", None)
    col("company_details").update_one({}, {"$set": data}, upsert=True)
    return {"success": True}



@app.post("/api/sales/migrate-customer-gst")
@app.post("/api/billing/sales/migrate-customer-gst")
async def migrate_customer_gst():
    """One-time migration: copy CustomerGST and StateCode from customers into sales records."""
    if not await ensure_db():
        return err("Database not connected", 503)
    try:
        # Build customer lookup map: Name → {GSTNo, StateCode}
        customers = list(col("customers").find({}, {"_id":0,"Name":1,"GSTNo":1,"StateCode":1}))
        cust_map = {c.get("Name","").strip().lower(): c for c in customers if c.get("Name")}

        # Find all sales records that don't have CustomerGST yet
        sales = list(col("sales_records").find(
            {"$or": [{"CustomerGST": {"$exists": False}}, {"CustomerGST": ""}]},
            {"_id":1, "Customer":1}
        ))
        updated = 0
        for s in sales:
            name = (s.get("Customer") or "").strip().lower()
            c = cust_map.get(name)
            if c and (c.get("GSTNo") or c.get("StateCode")):
                col("sales_records").update_one(
                    {"_id": s["_id"]},
                    {"$set": {
                        "CustomerGST": c.get("GSTNo", ""),
                        "CustomerStateCode": c.get("StateCode", "")
                    }}
                )
                updated += 1
        return {"success": True, "updated": updated, "total": len(sales)}
    except Exception as e:
        return err(str(e), 500)


@app.post("/api/customers/merge-shared")
@app.post("/api/billing/customers/merge-shared")
async def merge_customers_to_shared():
    """One-time migration: copy Rainbow customers into RioPrintMedia.rio_clients."""
    if not await ensure_db(): return err("Database not connected", 503)
    try:
        if not _client: return err("No DB client")
        rainbow_clients = list(_client[MONGO_DB_RAINBOW]["rio_clients"].find({}, {"_id": 0}))
        merged = 0
        skipped = 0
        for c in rainbow_clients:
            name = (c.get("ClientName") or c.get("Name") or "").strip()
            if not name:
                continue
            exists = shared_col("rio_clients").find_one({"ClientName": {"$regex": f"^{re.escape(name)}$", "$options": "i"}})
            if exists:
                skipped += 1
                continue
            # Assign new Id
            new_id = next_id("rio_clients")
            c["Id"] = new_id
            c.pop("_id", None)
            shared_col("rio_clients").insert_one(c)
            merged += 1
        return ok({"success": True, "merged": merged, "skipped": skipped, "total": len(rainbow_clients)})
    except Exception as e:
        return err(str(e), 500)


@app.put("/api/categories")
@app.put("/api/billing/categories")
async def put_category(request: Request):
    """Rename a category or subcategory."""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    old_cat = (b.get("oldCategory") or "").strip()
    new_cat = (b.get("newCategory") or "").strip()
    old_sub = (b.get("oldSubCategory") or "").strip()
    new_sub = (b.get("newSubCategory") or "").strip()
    try:
        if old_sub and new_sub:
            # Rename subcategory
            col("expense_categories").update_many(
                {"CategoryName": old_cat, "SubCategoryName": old_sub},
                {"$set": {"SubCategoryName": new_sub}}
            )
            # Update existing expense records
            col("daily_expenses").update_many(
                {"Category": old_cat, "SubCategory": old_sub},
                {"$set": {"SubCategory": new_sub}}
            )
        elif old_cat and new_cat:
            # Rename category
            col("expense_categories").update_many(
                {"CategoryName": old_cat},
                {"$set": {"CategoryName": new_cat}}
            )
            # Update existing expense records
            col("daily_expenses").update_many(
                {"Category": old_cat},
                {"$set": {"Category": new_cat}}
            )
        return ok({"success": True})
    except Exception as e:
        return err(str(e), 500)

@app.post("/api/categories/add")
@app.post("/api/billing/categories/add")
async def add_category(request: Request):
    """Add a new category (no subcategory required)."""
    if not await ensure_db(): return err("Database not connected", 503)
    b = await request.json()
    cat = (b.get("CategoryName") or "").strip()
    sub = (b.get("SubCategoryName") or "").strip()
    if not cat: return err("Category name required")
    try:
        if sub:
            exists = col("expense_categories").find_one({"CategoryName": cat, "SubCategoryName": sub})
            if not exists:
                new_id = next_id("expense_categories")
                col("expense_categories").insert_one({"Id": new_id, "CategoryName": cat, "SubCategoryName": sub})
        else:
            # Add category with empty placeholder sub if it doesn't exist at all
            exists = col("expense_categories").find_one({"CategoryName": cat})
            if not exists:
                new_id = next_id("expense_categories")
                col("expense_categories").insert_one({"Id": new_id, "CategoryName": cat, "SubCategoryName": ""})
        return ok({"success": True})
    except Exception as e:
        return err(str(e), 500)


@app.post("/api/billing/sales/migrate-gst-rates")
@app.post("/api/sales/migrate-gst-rates")
async def migrate_gst_rates():
    """Patch GSTRate1 on old sales records from products collection."""
    if not await ensure_db(): return err("Database not connected", 503)
    try:
        sales = list(col("sales").find({"$or": [{"GSTRate1": {"$exists": False}}, {"GSTRate1": 0}]}))
        products = {p.get("ProductCode") or p.get("Id"): p for p in col("products").find({})}
        updated = 0
        for s in sales:
            pid = s.get("ProductId")
            if pid and str(pid) in products:
                gst = products[str(pid)].get("GSTRate") or products[str(pid)].get("gstRate") or 0
                if gst:
                    col("sales").update_one({"_id": s["_id"]}, {"$set": {"GSTRate1": float(gst)}})
                    updated += 1
        return ok({"success": True, "updated": updated})
    except Exception as e:
        return err(str(e), 500)


@app.delete("/api/attendance/record")
async def delete_record(name: str = Query(...), date: str = Query(...)):
    if not await ensure_db():
        return err("Database not connected", 503)
    result = col("attendance").delete_one({"name": name, "date": norm_date(date)})
    return ok({"deleted": result.deleted_count})

# ══════════════════════════════════════════════════════════════
# END ATTENDANCE
# ══════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════
# PURCHASE AND STOCK MODULE
# ══════════════════════════════════════════════════════════════
# Collections (company-separated via existing middleware):
#   suppliers        — supplier master
#   purchases        — purchase headers (P001, P002…)
#   purchase_items   — line items per purchase
#   stock_ledger     — every IN/OUT movement with running balance

# ── SUPPLIERS ─────────────────────────────────────────────────

@app.get("/api/billing/suppliers")
async def get_suppliers(q: Optional[str] = Query(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    query = {}
    if q:
        query = {"$or": [
            {"Name":    {"$regex": q, "$options": "i"}},
            {"GSTNo":   {"$regex": q, "$options": "i"}},
            {"Phone":   {"$regex": q, "$options": "i"}},
        ]}
    docs = list(col("suppliers").find(query, {"_id": 0}).sort("Name", 1))
    return JSONResponse(content={"data": docs, "total": len(docs)})

@app.get("/api/billing/suppliers/{sup_id}")
async def get_supplier(sup_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    doc = col("suppliers").find_one({"Id": sup_id}, {"_id": 0})
    if not doc: return err("Supplier not found", 404)
    return JSONResponse(content=doc)

@app.post("/api/billing/suppliers")
async def create_supplier(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    if not data.get("Name"): return err("Name is required")
    new_id = next_id("suppliers")
    doc = {
        "Id":            new_id,
        "Name":          data.get("Name", "").strip(),
        "ContactPerson": data.get("ContactPerson", "").strip(),
        "Phone":         data.get("Phone", "").strip(),
        "Email":         data.get("Email", "").strip(),
        "GSTNo":         data.get("GSTNo", "").strip(),
        "BillToAddress": data.get("BillToAddress", "").strip(),
        "BankDetails":   data.get("BankDetails", "").strip(),
        "CreatedAt":     datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    col("suppliers").insert_one(doc)
    return ok({"Id": new_id, "Name": doc["Name"]})

@app.put("/api/billing/suppliers/{sup_id}")
async def update_supplier(sup_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    if not data.get("Name"): return err("Name is required")
    update = {
        "Name":          data.get("Name", "").strip(),
        "ContactPerson": data.get("ContactPerson", "").strip(),
        "Phone":         data.get("Phone", "").strip(),
        "Email":         data.get("Email", "").strip(),
        "GSTNo":         data.get("GSTNo", "").strip(),
        "BillToAddress": data.get("BillToAddress", "").strip(),
        "BankDetails":   data.get("BankDetails", "").strip(),
    }
    result = col("suppliers").update_one({"Id": sup_id}, {"$set": update})
    if result.matched_count == 0: return err("Supplier not found", 404)
    return ok({"updated": True})

@app.delete("/api/billing/suppliers/{sup_id}")
async def delete_supplier(sup_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    # Block deletion if there are purchases referencing this supplier
    if col("purchases").find_one({"SupplierId": sup_id}):
        return err("Cannot delete — supplier has purchase records", 400)
    result = col("suppliers").delete_one({"Id": sup_id})
    if result.deleted_count == 0: return err("Supplier not found", 404)
    return ok({"deleted": True})

# ── PURCHASES ─────────────────────────────────────────────────

@app.get("/api/billing/purchases/next-no")
async def get_next_purchase_no():
    if not await ensure_db(): return err("Database not connected", 503)
    last = col("purchases").find_one({}, sort=[("Id", -1)])
    next_num = (last["Id"] + 1) if last else 1
    return ok({"PurchaseNo": f"P{next_num:03d}", "next": next_num})

@app.get("/api/billing/purchases")
async def get_purchases(q: Optional[str] = Query(None),
                        supplier_id: Optional[int] = Query(None),
                        page: int = Query(1), page_size: int = Query(50)):
    if not await ensure_db(): return err("Database not connected", 503)
    query = {}
    if q:
        query["$or"] = [
            {"PurchaseNo":    {"$regex": q, "$options": "i"}},
            {"SupplierName":  {"$regex": q, "$options": "i"}},
        ]
    if supplier_id:
        query["SupplierId"] = supplier_id
    total = col("purchases").count_documents(query)
    skip  = (page - 1) * page_size
    docs  = list(col("purchases").find(query, {"_id": 0})
                 .sort("Id", -1).skip(skip).limit(page_size))
    return JSONResponse(content={"data": docs, "total": total, "page": page, "pageSize": page_size})

@app.get("/api/billing/purchases/{purchase_id}")
async def get_purchase(purchase_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    doc = col("purchases").find_one({"Id": purchase_id}, {"_id": 0})
    if not doc: return err("Purchase not found", 404)
    items = list(col("purchase_items").find(
        {"PurchaseId": purchase_id}, {"_id": 0}).sort("SNo", 1))
    return JSONResponse(content={**doc, "Items": items})

@app.post("/api/billing/purchases")
async def create_purchase(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    if not data.get("SupplierId"): return err("SupplierId is required")
    items = data.get("Items", [])
    if not items: return err("At least one item is required")

    purchase_id   = next_id("purchases")
    purchase_no   = f"P{purchase_id:03d}"
    purchase_date = data.get("PurchaseDate", datetime.now().strftime("%Y-%m-%d"))
    supplier      = col("suppliers").find_one({"Id": int(data["SupplierId"])}, {"_id": 0})
    supplier_name = supplier["Name"] if supplier else data.get("SupplierName", "")

    sub_total = 0.0
    processed = []
    for i, it in enumerate(items):
        qty    = float(it.get("Qty", 0))
        rate   = float(it.get("Rate", 0))
        total  = qty * rate
        sub_total += total
        processed.append({
            "PurchaseId":  purchase_id,
            "SNo":         i + 1,
            "ProductName": it.get("ProductName", "").strip(),
            "HSN":         it.get("HSN", "").strip(),
            "Qty":         qty,
            "Unit":        it.get("Unit", "Nos").strip(),
            "Rate":        rate,
            "Total":       round(total, 2),
        })

    doc = {
        "Id":           purchase_id,
        "PurchaseNo":   purchase_no,
        "PurchaseDate": purchase_date,
        "SupplierId":   int(data["SupplierId"]),
        "SupplierName": supplier_name,
        "InvoiceRef":   data.get("InvoiceRef", "").strip(),
        "SubTotal":     round(sub_total, 2),
        "TotalAmount":  round(sub_total, 2),
        "Notes":        data.get("Notes", "").strip(),
        "CreatedAt":    datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    col("purchases").insert_one(doc)
    if processed:
        col("purchase_items").insert_many(processed)

    # Automatically write Stock IN entries for each item
    for it in processed:
        if it["ProductName"] and it["Qty"] > 0:
            stock_id = next_id("stock_ledger")
            col("stock_ledger").insert_one({
                "Id":          stock_id,
                "Date":        purchase_date,
                "ProductName": it["ProductName"],
                "Type":        "IN",
                "Qty":         it["Qty"],
                "Unit":        it["Unit"],
                "Rate":        it["Rate"],
                "Reference":   purchase_no,
                "Remarks":     f"Purchase from {supplier_name}",
                "CreatedAt":   datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })

    return ok({"Id": purchase_id, "PurchaseNo": purchase_no})

@app.put("/api/billing/purchases/{purchase_id}")
async def update_purchase(purchase_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    purchase = col("purchases").find_one({"Id": purchase_id})
    if not purchase: return err("Purchase not found", 404)
    data = await request.json()
    if not data.get("SupplierId"): return err("SupplierId is required")
    items = data.get("Items", [])
    if not items: return err("At least one item is required")

    old_no        = purchase["PurchaseNo"]
    purchase_date = data.get("PurchaseDate", purchase.get("PurchaseDate"))
    supplier      = col("suppliers").find_one({"Id": int(data["SupplierId"])}, {"_id": 0})
    supplier_name = supplier["Name"] if supplier else data.get("SupplierName", "")

    sub_total = 0.0
    processed = []
    for i, it in enumerate(items):
        qty    = float(it.get("Qty", 0))
        rate   = float(it.get("Rate", 0))
        total  = qty * rate
        sub_total += total
        processed.append({
            "PurchaseId":  purchase_id,
            "SNo":         i + 1,
            "ProductName": it.get("ProductName", "").strip(),
            "HSN":         it.get("HSN", "").strip(),
            "Qty":         qty,
            "Unit":        it.get("Unit", "Nos").strip(),
            "Rate":        rate,
            "Total":       round(total, 2),
        })

    col("purchases").update_one({"Id": purchase_id}, {"$set": {
        "PurchaseDate": purchase_date,
        "SupplierId":   int(data["SupplierId"]),
        "SupplierName": supplier_name,
        "InvoiceRef":   data.get("InvoiceRef", "").strip(),
        "SubTotal":     round(sub_total, 2),
        "TotalAmount":  round(sub_total, 2),
        "Notes":        data.get("Notes", "").strip(),
    }})

    # Replace purchase_items
    col("purchase_items").delete_many({"PurchaseId": purchase_id})
    if processed:
        col("purchase_items").insert_many(processed)

    # Replace the auto-generated Stock IN entries for this purchase
    col("stock_ledger").delete_many({"Reference": old_no, "Type": "IN"})
    for it in processed:
        if it["ProductName"] and it["Qty"] > 0:
            stock_id = next_id("stock_ledger")
            col("stock_ledger").insert_one({
                "Id":          stock_id,
                "Date":        purchase_date,
                "ProductName": it["ProductName"],
                "Type":        "IN",
                "Qty":         it["Qty"],
                "Unit":        it["Unit"],
                "Rate":        it["Rate"],
                "Reference":   old_no,
                "Remarks":     f"Purchase from {supplier_name}",
                "CreatedAt":   datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })

    return ok({"Id": purchase_id, "PurchaseNo": old_no})

@app.delete("/api/billing/purchases/{purchase_id}")
async def delete_purchase(purchase_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    purchase = col("purchases").find_one({"Id": purchase_id})
    if not purchase: return err("Purchase not found", 404)
    # Remove the auto-generated stock IN entries for this purchase
    col("stock_ledger").delete_many({"Reference": purchase["PurchaseNo"], "Type": "IN"})
    col("purchase_items").delete_many({"PurchaseId": purchase_id})
    col("purchases").delete_one({"Id": purchase_id})
    return ok({"deleted": True})

# ── STOCK LEDGER ──────────────────────────────────────────────

@app.get("/api/billing/stock/ledger")
async def get_stock_ledger(product: Optional[str] = Query(None),
                           type_filter: Optional[str] = Query(None),
                           date_from: Optional[str] = Query(None),
                           date_to: Optional[str] = Query(None)):
    if not await ensure_db(): return err("Database not connected", 503)
    query = {}
    if product:
        query["ProductName"] = {"$regex": product, "$options": "i"}
    if type_filter in ("IN", "OUT"):
        query["Type"] = type_filter
    if date_from or date_to:
        query["Date"] = {}
        if date_from: query["Date"]["$gte"] = date_from
        if date_to:   query["Date"]["$lte"] = date_to
    docs = list(col("stock_ledger").find(query, {"_id": 0}).sort([("Date", 1), ("Id", 1)]))
    # Compute running balance per product
    balances = {}
    for d in docs:
        p = d["ProductName"]
        balances.setdefault(p, 0)
        qty = float(d.get("Qty", 0))
        if d["Type"] == "IN":  balances[p] += qty
        else:                  balances[p] -= qty
        d["Balance"] = round(balances[p], 2)
    docs.reverse()   # most recent first for display
    return JSONResponse(content={"data": docs, "total": len(docs)})

@app.get("/api/billing/stock/products")
async def get_stock_products():
    """Distinct product names that appear in the ledger — for dropdowns."""
    if not await ensure_db(): return err("Database not connected", 503)
    names = col("stock_ledger").distinct("ProductName")
    names.sort()
    return JSONResponse(content={"data": names})

@app.get("/api/billing/stock/summary")
async def get_stock_summary():
    """Current balance per product — for dashboard widget."""
    if not await ensure_db(): return err("Database not connected", 503)
    pipeline = [
        {"$group": {
            "_id": "$ProductName",
            "in_qty":  {"$sum": {"$cond": [{"$eq": ["$Type","IN"]},  {"$toDouble": "$Qty"}, 0]}},
            "out_qty": {"$sum": {"$cond": [{"$eq": ["$Type","OUT"]}, {"$toDouble": "$Qty"}, 0]}},
        }},
        {"$project": {
            "ProductName": "$_id",
            "Balance": {"$subtract": ["$in_qty", "$out_qty"]},
            "InTotal": "$in_qty", "OutTotal": "$out_qty",
        }},
        {"$sort": {"ProductName": 1}}
    ]
    docs = list(col("stock_ledger").aggregate(pipeline))
    for d in docs: d.pop("_id", None)
    return JSONResponse(content={"data": docs})

@app.post("/api/billing/stock/out")
async def add_stock_out(request: Request):
    """Manual OUT entry — posted by office after raising an invoice."""
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    product = data.get("ProductName", "").strip()
    qty     = float(data.get("Qty", 0))
    if not product: return err("ProductName is required")
    if qty <= 0:    return err("Qty must be positive")
    stock_id = next_id("stock_ledger")
    col("stock_ledger").insert_one({
        "Id":          stock_id,
        "Date":        data.get("Date", datetime.now().strftime("%Y-%m-%d")),
        "ProductName": product,
        "Type":        "OUT",
        "Qty":         qty,
        "Unit":        data.get("Unit", "Nos").strip(),
        "Rate":        float(data.get("Rate", 0)),
        "CustomerName": data.get("CustomerName", "").strip(),
        "JobName":     data.get("JobName", "").strip(),
        "JobSize":     data.get("JobSize", "").strip(),
        "JobQty":      data.get("JobQty", "").strip(),
        "UpdatedBy":   data.get("UpdatedBy", "").strip(),
        "Reference":   data.get("Reference", "").strip(),
        "Remarks":     data.get("Remarks", "").strip(),
        "CreatedAt":   datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    })
    return ok({"Id": stock_id})

@app.put("/api/billing/stock/ledger/{entry_id}")
async def update_stock_entry(entry_id: int, request: Request):
    """Edit a manual OUT entry only (auto IN entries are only changed via the Purchase)."""
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    entry = col("stock_ledger").find_one({"Id": entry_id})
    if not entry: return err("Entry not found", 404)
    if entry.get("Type") == "IN":
        return err("Cannot edit an auto IN entry — edit the Purchase instead", 400)
    product = data.get("ProductName", "").strip()
    qty     = float(data.get("Qty", 0))
    if not product: return err("ProductName is required")
    if qty <= 0:    return err("Qty must be positive")
    col("stock_ledger").update_one({"Id": entry_id}, {"$set": {
        "Date":        data.get("Date", entry.get("Date")),
        "ProductName": product,
        "Qty":         qty,
        "Unit":        data.get("Unit", "Nos").strip(),
        "Rate":        float(data.get("Rate", 0)),
        "CustomerName": data.get("CustomerName", "").strip(),
        "JobName":     data.get("JobName", "").strip(),
        "JobSize":     data.get("JobSize", "").strip(),
        "JobQty":      data.get("JobQty", "").strip(),
        "UpdatedBy":   data.get("UpdatedBy", "").strip(),
        "Reference":   data.get("Reference", "").strip(),
        "Remarks":     data.get("Remarks", "").strip(),
    }})
    return ok({"updated": True})

@app.delete("/api/billing/stock/ledger/{entry_id}")
async def delete_stock_entry(entry_id: int):
    """Delete a manual OUT entry only (auto IN entries deleted via purchase delete)."""
    if not await ensure_db(): return err("Database not connected", 503)
    entry = col("stock_ledger").find_one({"Id": entry_id})
    if not entry: return err("Entry not found", 404)
    if entry.get("Type") == "IN":
        return err("Cannot delete an auto IN entry — delete the Purchase instead", 400)
    col("stock_ledger").delete_one({"Id": entry_id})
    return ok({"deleted": True})

# ── PURCHASE PRODUCTS CATALOG (Name + HSN, used by Purchases and Stock OUT) ──

@app.get("/api/billing/purchase-products")
async def get_purchase_products():
    if not await ensure_db(): return err("Database not connected", 503)
    docs = list(col("purchase_products").find({}, {"_id": 0}).sort("Name", 1))
    return JSONResponse(content={"data": docs})

@app.post("/api/billing/purchase-products")
async def add_purchase_product(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    name = data.get("Name", "").strip()
    if not name: return err("Product name is required")
    prod_id = next_id("purchase_products")
    col("purchase_products").insert_one({
        "Id": prod_id, "Name": name, "Size": data.get("Size", "").strip(), "HSN": data.get("HSN", "").strip(),
        "CreatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    })
    return ok({"Id": prod_id})

@app.put("/api/billing/purchase-products/{prod_id}")
async def update_purchase_product(prod_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    name = data.get("Name", "").strip()
    if not name: return err("Product name is required")
    r = col("purchase_products").update_one({"Id": prod_id}, {"$set": {
        "Name": name, "Size": data.get("Size", "").strip(), "HSN": data.get("HSN", "").strip(),
    }})
    if r.matched_count == 0: return err("Product not found", 404)
    return ok({"updated": True})

@app.delete("/api/billing/purchase-products/{prod_id}")
async def delete_purchase_product(prod_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("purchase_products").delete_one({"Id": prod_id})
    return ok({"deleted": True})

# ── EMPLOYEES (used by "Updated By" on Stock OUT entries) ────────────

@app.get("/api/billing/employees")
async def get_employees():
    if not await ensure_db(): return err("Database not connected", 503)
    docs = list(col("employees").find({}, {"_id": 0}).sort("Name", 1))
    return JSONResponse(content={"data": docs})

@app.post("/api/billing/employees")
async def add_employee(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    name = data.get("Name", "").strip()
    if not name: return err("Employee name is required")
    emp_id = next_id("employees")
    col("employees").insert_one({
        "Id": emp_id, "Name": name,
        "CreatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    })
    return ok({"Id": emp_id})

@app.put("/api/billing/employees/{emp_id}")
async def update_employee(emp_id: int, request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    name = data.get("Name", "").strip()
    if not name: return err("Employee name is required")
    r = col("employees").update_one({"Id": emp_id}, {"$set": {"Name": name}})
    if r.matched_count == 0: return err("Employee not found", 404)
    return ok({"updated": True})

@app.delete("/api/billing/employees/{emp_id}")
async def delete_employee(emp_id: int):
    if not await ensure_db(): return err("Database not connected", 503)
    col("employees").delete_one({"Id": emp_id})
    return ok({"deleted": True})

# ── STOCK MOBILE PIN GATE + ACCESS LOG ────────────────────────
# Shared across both companies (one link, one team) — not company-scoped.

def _client_ip(request: Request) -> str:
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    return request.client.host if request.client else "unknown"

DEFAULT_STOCK_PIN = "1234"  # change this on first use via the Access Log screen in Purchase & Stock
DEFAULT_STOCK_PIN_SESSION_DAYS = 7

@app.get("/api/billing/stock-pin/config")
async def get_stock_pin_config():
    """Returns whether a PIN is set and how many days a device stays remembered.
    Never returns the PIN itself."""
    if not await ensure_db(): return err("Database not connected", 503)
    cfg = shared_col("stock_pin_config").find_one({"_key": "main"}, {"_id": 0})
    return JSONResponse(content={
        "sessionDays": (cfg or {}).get("SessionDays", DEFAULT_STOCK_PIN_SESSION_DAYS),
        "configured": bool(cfg and cfg.get("Pin")),
    })

@app.post("/api/billing/stock-pin/set")
async def set_stock_pin(request: Request):
    """Admin-only in practice (gated on the frontend, like other admin actions in this app)."""
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    pin = str(data.get("Pin", "")).strip()
    if not re.fullmatch(r"\d{4}", pin):
        return err("PIN must be exactly 4 digits")
    session_days = int(data.get("SessionDays", DEFAULT_STOCK_PIN_SESSION_DAYS) or DEFAULT_STOCK_PIN_SESSION_DAYS)
    shared_col("stock_pin_config").update_one(
        {"_key": "main"},
        {"$set": {"_key": "main", "Pin": pin, "SessionDays": session_days,
                   "UpdatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}},
        upsert=True
    )
    return ok({"updated": True})

@app.post("/api/billing/stock-pin/verify")
async def verify_stock_pin(request: Request):
    if not await ensure_db(): return err("Database not connected", 503)
    data = await request.json()
    pin = str(data.get("Pin", "")).strip()
    device = str(data.get("Device", "")).strip()[:200]
    cfg = shared_col("stock_pin_config").find_one({"_key": "main"}, {"_id": 0})
    correct_pin = (cfg or {}).get("Pin", DEFAULT_STOCK_PIN)
    success = (pin == correct_pin)
    log_id = next_id("stock_access_log")
    shared_col("stock_access_log").insert_one({
        "Id": log_id,
        "Timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "IP": _client_ip(request),
        "Device": device or request.headers.get("user-agent", "unknown")[:200],
        "Success": success,
    })
    if not success:
        return err("Incorrect PIN", 401)
    return ok({"verified": True, "sessionDays": (cfg or {}).get("SessionDays", DEFAULT_STOCK_PIN_SESSION_DAYS)})

@app.get("/api/billing/stock-access-log")
async def get_stock_access_log(limit: int = Query(100, ge=1, le=500)):
    if not await ensure_db(): return err("Database not connected", 503)
    docs = list(shared_col("stock_access_log").find({}, {"_id": 0}).sort("Id", -1).limit(limit))
    return JSONResponse(content={"data": docs})

# ══════════════════════════════════════════════════════════════
# END PURCHASE AND STOCK
# ══════════════════════════════════════════════════════════════
