# jobs/cme_common.py
import json
import os, time, calendar, requests, pandas as pd
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
os.makedirs(DATA_DIR, exist_ok=True)

SOURCE_DICT = {
    "urea-granular-fob-us-gulf": {
        "product": "FERTDU", "Location": "US Gulf", "prod_id": 8675,
        "commodity":"agriculture", "sub_commodity":"fertilizer"
    },
    "urea-granular-cfr-brazil": {
        "product":"FERTDU", "Location":"Brazil", "prod_id":8677,
        "commodity":"agriculture", "sub_commodity":"fertilizer"
    },
    "natural-gas": {
        "product":"NAT_GAS", "Location":"Louisiana", "prod_id":444,
        "commodity":"energy", "sub_commodity":"natural-gas"
    },
    "brent-crude-oil": {
        "product":"OIL", "Location":"Norway", "prod_id":421,
        "commodity":"energy", "sub_commodity":"crude-oil"
    },
    # You can add more keys from your original list if needed
}

def build_headers(commodity: str, sub_commodity: str, slug: str) -> dict:
    return {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:131.0) Gecko/20100101 Firefox/131.0",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.5",
        "Referer": f"https://www.cmegroup.com/markets/{commodity}/{sub_commodity}/{slug}.settlements.html",
        "Connection": "keep-alive",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-origin",
    }

def _get_df_from_link(settlement_link: str, date_str: str, headers: dict) -> pd.DataFrame | None:
    r = requests.get(settlement_link, headers=headers, timeout=30)
    r.raise_for_status()
    try:
        raw = r.json()
        if "settlements" not in raw:
            return None
        df = pd.DataFrame(raw["settlements"])
        if df.empty: return None
        df["Settlement Date"] = date_str
        df = df[df["month"] != "Total"]
        df["month"] = df["month"].str.replace("JLY", "JUL", regex=False)
        df["month"] = pd.to_datetime(df["month"], format="%b %y", errors="coerce")
        return df
    except Exception:
        return None

def _process_df(settlement_df: pd.DataFrame, product: str, location: str, detail: str) -> pd.DataFrame:
    df = settlement_df[["month", "settle", "Settlement Date"]].rename(columns={"month":"Date","settle":"Value"})
    df["Value"] = pd.to_numeric(df["Value"], errors="coerce")
    df["Settlement Date"] = pd.to_datetime(df["Settlement Date"], errors="coerce", format="%m/%d/%Y").fillna(pd.to_datetime(df["Settlement Date"], errors="coerce"))
    df["Product"] = product
    df["Location"] = location
    df["Quote Type"] = "settlement"
    df["detail"] = detail
    return df[["Date","Location","Product","Value","Quote Type","Settlement Date","detail"]]

def fetch_product_dataframe(slug: str, max_dates: int = 20, sleep_sec: float = 0.2) -> pd.DataFrame:
    meta = SOURCE_DICT[slug]
    prod_id = meta["prod_id"]; product = meta["product"]; location = meta["Location"]
    commodity = meta["commodity"]; sub_commodity = meta["sub_commodity"]
    headers = build_headers(commodity, sub_commodity, slug)

    base_link = f"https://www.cmegroup.com/CmeWS/mvc/Settlements/Futures/Settlements/{prod_id}/"
    trade_dates_link = f"https://www.cmegroup.com/CmeWS/mvc/Settlements/Futures/TradeDate/{prod_id}?isProtected&_t={str(calendar.timegm(time.gmtime()))}"

    r = requests.get(trade_dates_link, headers=headers, timeout=30)
    r.raise_for_status()
    date_list = [item[0] for item in r.json()]
    date_list = date_list[:max_dates] if max_dates else date_list

    out = []
    for d in date_list:
        url = base_link + f"FUT?strategy=DEFAULT&tradeDate={d}&pageSize=500&isProtected&_t={str(calendar.timegm(time.gmtime()))}"
        df = _get_df_from_link(url, d, headers)
        if df is not None and not df.empty:
            out.append(_process_df(df, product, location, slug))
        time.sleep(sleep_sec)

    if not out:
        return pd.DataFrame(columns=["Date","Location","Product","Value","Quote Type","Settlement Date","detail"])
    final_df = pd.concat(out, ignore_index=True)
    final_df = final_df.dropna(subset=["Date"]).sort_values(["Date","Settlement Date"])
    return final_df

def save_outputs(slug: str, df: pd.DataFrame) -> tuple[str, str]:
    csv_path = os.path.join(DATA_DIR, f"{slug}.csv")
    df.to_csv(csv_path, index=False, encoding="utf-8")
    # metrics
    rows = len(df)
    last_month = df["Date"].max() if rows else None
    last_row = df.sort_values("Date").tail(1)
    last_value = float(last_row["Value"].iloc[0]) if not last_row.empty and pd.notna(last_row["Value"].iloc[0]) else None
    metrics = {
        "product_slug": slug,
        "rows": int(rows),
        "min_date": str(df["Date"].min()) if rows else None,
        "max_date": str(last_month) if last_month is not None else None,
        "last_value": last_value,
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    metrics_path = os.path.join(DATA_DIR, f"{slug}_metrics.json")
    with open(metrics_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2)
    return csv_path, metrics_path

def run_product_job(slug: str, max_dates: int = 20):
    df = fetch_product_dataframe(slug, max_dates=max_dates)
    csv_path, metrics_path = save_outputs(slug, df)
    # Helpful stdout for main.py logs
    print(f"[CME] {slug} -> rows={len(df)} csv={csv_path} metrics={metrics_path}")