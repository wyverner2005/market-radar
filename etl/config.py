"""Market Radar V1.0 — Autonomous Configuration & Market Taxonomy.

Zero LLM dependencies. Traditional finance only (NO crypto).
Separates canonical mutually-exclusive sectors (sum of turnover share = 100%)
from overlapping thematic concept clusters (never summed into market totals).
"""

from __future__ import annotations

from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DB_PATH = DATA_DIR / "market_radar.sqlite3"
SITE_DATA_DIR = BASE_DIR / "site" / "data"

# =============================================================================
# TWSE / TPEx Official Industry Code Map (產業別代碼 → 標準板塊名稱)
# =============================================================================
TW_INDUSTRY_CODE_MAP: dict[str, str] = {
    "01": "水泥",
    "02": "食品",
    "03": "塑膠",
    "04": "紡織纖維",
    "05": "電機機械",
    "06": "電器電纜",
    "08": "玻璃陶瓷",
    "09": "造紙",
    "10": "鋼鐵",
    "11": "橡膠",
    "12": "汽車",
    "14": "建材營造",
    "15": "航運",
    "16": "觀光餐旅",
    "17": "金融保險",
    "18": "貿易百貨",
    "19": "綜合",
    "20": "其他",
    "21": "化學",
    "22": "生技醫療",
    "23": "油電燃氣",
    "24": "半導體",
    "25": "電腦及週邊",
    "26": "光電",
    "27": "通信網路",
    "28": "電子零組件",
    "29": "電子通路",
    "30": "資訊服務",
    "31": "其他電子",
    "32": "文化創意",
    "33": "農業科技",
    "34": "電子商務",
    "35": "綠能環保",
    "36": "數位雲端",
    "37": "運動休閒",
    "38": "居家生活",
}

# =============================================================================
# Taiwan Curated Liquid Leaders (Core Universe for fast 1D + 1H chart wall &
# sub-industry / theme analytics; full market breadth & turnover share uses
# ALL ~1,800+ TWSE + TPEx stocks from official OpenAPI daily files)
# Tuple: (code, yahoo_suffix, name, canonical_sector, sub_industry, [themes])
# =============================================================================
TW_CORE_STOCKS: list[tuple[str, str, str, str, str, list[str]]] = [
    # 半導體 — 晶圓代工
    ("2330", ".TW", "台積電", "半導體", "晶圓代工", ["AI 伺服器", "先進封裝"]),
    ("2303", ".TW", "聯電", "半導體", "晶圓代工", []),
    ("6770", ".TW", "力積電", "半導體", "晶圓代工", ["記憶體"]),
    ("5347", ".TWO", "世界", "半導體", "晶圓代工", []),
    # 半導體 — IC 設計
    ("2454", ".TW", "聯發科", "半導體", "IC 設計", ["AI 伺服器"]),
    ("3034", ".TW", "聯詠", "半導體", "IC 設計", []),
    ("2379", ".TW", "瑞昱", "半導體", "IC 設計", ["光通訊"]),
    ("5269", ".TW", "祥碩", "半導體", "IC 設計", ["AI 伺服器"]),
    ("5274", ".TWO", "信驊", "半導體", "IC 設計", ["AI 伺服器"]),
    ("3661", ".TW", "世芯-KY", "半導體", "矽智財", ["AI 伺服器"]),
    ("3443", ".TW", "創意", "半導體", "矽智財", ["AI 伺服器", "先進封裝"]),
    ("3529", ".TWO", "力旺", "半導體", "矽智財", []),
    ("6531", ".TW", "愛普*", "半導體", "矽智財", ["記憶體"]),
    ("6643", ".TWO", "M31", "半導體", "矽智財", []),
    # 半導體 — 記憶體
    ("2408", ".TW", "南亞科", "半導體", "記憶體", []),
    ("2344", ".TW", "華邦電", "半導體", "記憶體", []),
    ("2337", ".TW", "旺宏", "半導體", "記憶體", []),
    ("8299", ".TWO", "群聯", "半導體", "記憶體", ["AI 伺服器"]),
    ("3260", ".TWO", "威剛", "半導體", "記憶體", []),
    # 半導體 — 先進封裝 / 設備 / 測試介面
    ("3711", ".TW", "日月光投控", "半導體", "先進封裝", ["AI 伺服器"]),
    ("2449", ".TW", "京元電子", "半導體", "先進封裝", ["AI 伺服器"]),
    ("6239", ".TW", "力成", "半導體", "先進封裝", ["記憶體"]),
    ("3131", ".TWO", "弘塑", "半導體", "半導體設備", ["先進封裝"]),
    ("3583", ".TW", "辛耘", "半導體", "半導體設備", ["先進封裝"]),
    ("6187", ".TWO", "萬潤", "半導體", "半導體設備", ["先進封裝"]),
    ("3680", ".TWO", "家登", "半導體", "半導體設備", ["先進封裝"]),
    ("6515", ".TW", "穎崴", "半導體", "測試介面", ["AI 伺服器", "先進封裝"]),
    ("6223", ".TWO", "旺矽", "半導體", "測試介面", ["AI 伺服器", "光通訊"]),
    ("6510", ".TWO", "精測", "半導體", "測試介面", ["先進封裝"]),
    # 電腦及週邊 / AI 伺服器 / 散熱
    ("2382", ".TW", "廣達", "電腦及週邊", "AI 伺服器組裝", ["AI 伺服器"]),
    ("3231", ".TW", "緯創", "電腦及週邊", "AI 伺服器組裝", ["AI 伺服器"]),
    ("6669", ".TW", "緯穎", "電腦及週邊", "AI 伺服器組裝", ["AI 伺服器"]),
    ("2356", ".TW", "英業達", "電腦及週邊", "AI 伺服器組裝", ["AI 伺服器"]),
    ("2376", ".TW", "技嘉", "電腦及週邊", "AI 伺服器組裝", ["AI 伺服器"]),
    ("2357", ".TW", "華碩", "電腦及週邊", "品牌電腦", ["AI 伺服器"]),
    ("3017", ".TW", "奇鋐", "電腦及週邊", "散熱模組", ["散熱", "AI 伺服器"]),
    ("3324", ".TWO", "雙鴻", "電腦及週邊", "散熱模組", ["散熱", "AI 伺服器"]),
    ("2421", ".TW", "建準", "電子零組件", "散熱風扇", ["散熱", "AI 伺服器"]),
    ("3653", ".TW", "健策", "電子零組件", "散熱均熱片", ["散熱", "AI 伺服器", "先進封裝"]),
    # 電子零組件 — 電源 / PCB / CCL
    ("2308", ".TW", "台達電", "電子零組件", "電源供應", ["電源供應", "AI 伺服器", "機器人"]),
    ("2301", ".TW", "光寶科", "電腦及週邊", "電源供應", ["電源供應", "AI 伺服器"]),
    ("2383", ".TW", "台光電", "電子零組件", "銅箔基板 CCL", ["PCB / CCL", "AI 伺服器"]),
    ("6274", ".TWO", "台燿", "電子零組件", "銅箔基板 CCL", ["PCB / CCL", "AI 伺服器"]),
    ("2368", ".TW", "金像電", "電子零組件", "高階 PCB", ["PCB / CCL", "AI 伺服器"]),
    ("3037", ".TW", "欣興", "電子零組件", "ABF 載板", ["PCB / CCL", "先進封裝"]),
    ("8046", ".TW", "南電", "電子零組件", "ABF 載板", ["PCB / CCL"]),
    ("3189", ".TW", "景碩", "半導體", "ABF 載板", ["PCB / CCL"]),
    ("2327", ".TW", "國巨", "電子零組件", "被動元件", ["AI 伺服器"]),
    ("3533", ".TW", "嘉澤", "電子零組件", "高速連接器", ["AI 伺服器"]),
    ("3665", ".TW", "貿聯-KY", "其他電子", "高速線束", ["AI 伺服器", "機器人"]),
    ("2313", ".TW", "華通", "電子零組件", "HDI 板", ["PCB / CCL"]),
    # 其他電子
    ("2317", ".TW", "鴻海", "其他電子", "EMS 代工", ["AI 伺服器", "機器人"]),
    ("2360", ".TW", "致茂", "其他電子", "量測設備", ["半導體設備", "AI 伺服器", "電源供應"]),
    ("2404", ".TW", "漢唐", "其他電子", "廠務工程", ["半導體設備"]),
    ("6196", ".TW", "帆宣", "其他電子", "廠務設備", ["半導體設備"]),
    ("2359", ".TW", "所羅門", "其他電子", "機器視覺", ["機器人"]),
    # 通信網路 / 光通訊
    ("2345", ".TW", "智邦", "通信網路", "AI 交換器", ["光通訊", "AI 伺服器"]),
    ("3450", ".TW", "聯鈞", "半導體", "光收發封測", ["光通訊", "先進封裝"]),
    ("4979", ".TWO", "華星光", "通信網路", "光收發模組", ["光通訊"]),
    ("3363", ".TWO", "上詮", "通信網路", "矽光子 CPO", ["光通訊"]),
    ("3163", ".TWO", "波若威", "通信網路", "光纖被動元件", ["光通訊"]),
    ("6442", ".TW", "光聖", "通信網路", "光通訊連接器", ["光通訊"]),
    ("2412", ".TW", "中華電", "通信網路", "電信營運", []),
    # 光電
    ("3008", ".TW", "大立光", "光電", "光學鏡頭", ["機器人"]),
    ("3406", ".TW", "玉晶光", "光電", "光學鏡頭", []),
    ("3019", ".TW", "亞光", "光電", "光學鏡頭", ["機器人"]),
    ("2409", ".TW", "友達", "光電", "面板顯示", []),
    ("3481", ".TW", "群創", "光電", "面板顯示", ["先進封裝"]),
    # 電機機械 — 重電 / 機器人
    ("1519", ".TW", "華城", "電機機械", "重電變壓器", ["重電電網", "電源供應"]),
    ("1503", ".TW", "士電", "電機機械", "重電設備", ["重電電網"]),
    ("1513", ".TW", "中興電", "電機機械", "GIS 開關", ["重電電網"]),
    ("1514", ".TW", "亞力", "電機機械", "配電盤設備", ["重電電網"]),
    ("1504", ".TW", "東元", "電機機械", "馬達與機電", ["重電電網", "機器人"]),
    ("2049", ".TW", "上銀", "電機機械", "傳動元件", ["機器人"]),
    ("1590", ".TW", "亞德客-KY", "電機機械", "氣動元件", ["機器人"]),
    ("4576", ".TW", "大銀微系統", "電機機械", "精密定位", ["機器人", "半導體設備"]),
    # 電器電纜
    ("1605", ".TW", "華新", "電器電纜", "線纜不鏽鋼", ["重電電網"]),
    ("1609", ".TW", "大亞", "電器電纜", "電力電纜", ["重電電網"]),
    # 航運 / 軍工航太
    ("2603", ".TW", "長榮", "航運", "貨櫃航運", []),
    ("2609", ".TW", "陽明", "航運", "貨櫃航運", []),
    ("2615", ".TW", "萬海", "航運", "貨櫃航運", []),
    ("2618", ".TW", "長榮航", "航運", "航空客貨運", []),
    ("2610", ".TW", "華航", "航運", "航空客貨運", []),
    ("2634", ".TW", "漢翔", "航運", "航太軍工", ["軍工航太"]),
    ("8033", ".TW", "雷虎", "其他", "無人機載具", ["軍工航太"]),
    ("2645", ".TW", "長榮航太", "航運", "航太維修", ["軍工航太"]),
    ("5222", ".TW", "全訊", "半導體", "國防微波 IC", ["軍工航太"]),
    ("8222", ".TW", "寶一", "電機機械", "航太引擎零組件", ["軍工航太"]),
    # 金融保險
    ("2881", ".TW", "富邦金", "金融保險", "大型金控", []),
    ("2882", ".TW", "國泰金", "金融保險", "大型金控", []),
    ("2891", ".TW", "中信金", "金融保險", "大型金控", []),
    ("2886", ".TW", "兆豐金", "金融保險", "公股金控", []),
    ("2884", ".TW", "玉山金", "金融保險", "銀行金控", []),
    ("2885", ".TW", "元大金", "金融保險", "證券金控", []),
    ("2892", ".TW", "第一金", "金融保險", "公股金控", []),
    # 生技醫療
    ("6446", ".TW", "藥華藥", "生技醫療", "新藥研發", ["生技醫療"]),
    ("1795", ".TW", "美時", "生技醫療", "特殊學名藥", ["生技醫療"]),
    ("6472", ".TW", "保瑞", "生技醫療", "CDMO 代工", ["生技醫療"]),
    ("4743", ".TWO", "合一", "生技醫療", "新藥研發", ["生技醫療"]),
    ("4147", ".TWO", "中裕", "生技醫療", "新藥研發", ["生技醫療"]),
    # 建材營造 / 鋼鐵 / 塑化 / 食品 / 資訊服務 / 電子通路
    ("2542", ".TW", "興富發", "建材營造", "住宅建設", []),
    ("2520", ".TW", "冠德", "建材營造", "住宅建設", []),
    ("2002", ".TW", "中鋼", "鋼鐵", "高爐一貫廠", []),
    ("2027", ".TW", "大成鋼", "鋼鐵", "不鏽鋼通路", []),
    ("1301", ".TW", "台塑", "塑膠", "石化原料", []),
    ("1303", ".TW", "南亞", "塑膠", "電子材料與塑化", ["PCB / CCL"]),
    ("1717", ".TW", "長興", "化學", "特用化學", ["半導體設備"]),
    ("1216", ".TW", "統一", "食品", "民生食品", []),
    ("3702", ".TW", "大聯大", "電子通路", "半導體通路", []),
    ("3036", ".TW", "文曄", "電子通路", "半導體通路", ["AI 伺服器"]),
    ("2453", ".TW", "凌群", "資訊服務", "系統整合", []),
    ("6112", ".TW", "邁達特", "資訊服務", "雲端資訊服務", []),
    ("9958", ".TW", "世紀鋼", "鋼鐵", "離岸風電鋼構", ["重電電網"]),
]

# =============================================================================
# US GICS 11 Sectors (Canonical ETF Proxy + Leaders)
# =============================================================================
US_GICS_SECTORS: list[dict[str, str]] = [
    {"code": "XLK", "name": "Technology", "zh": "資訊科技"},
    {"code": "XLC", "name": "Communication Services", "zh": "通訊服務"},
    {"code": "XLY", "name": "Consumer Discretionary", "zh": "非必需消費"},
    {"code": "XLF", "name": "Financials", "zh": "金融"},
    {"code": "XLV", "name": "Health Care", "zh": "醫療保健"},
    {"code": "XLI", "name": "Industrials", "zh": "工業"},
    {"code": "XLE", "name": "Energy", "zh": "能源"},
    {"code": "XLB", "name": "Materials", "zh": "原物料"},
    {"code": "XLP", "name": "Consumer Staples", "zh": "必需消費"},
    {"code": "XLU", "name": "Utilities", "zh": "公用事業"},
    {"code": "XLRE", "name": "Real Estate", "zh": "房地產"},
]

# US Sub-Industry Benchmark ETFs (for Industry Explorer)
US_SUBINDUSTRY_ETFS: list[dict[str, str]] = [
    {"code": "SMH", "name": "Semiconductors", "sector": "Technology", "zh": "半導體"},
    {"code": "IGV", "name": "Software & Cloud", "sector": "Technology", "zh": "軟體與雲端"},
    {"code": "CIBR", "name": "Cybersecurity", "sector": "Technology", "zh": "網路資安"},
    {"code": "ITA", "name": "Aerospace & Defense", "sector": "Industrials", "zh": "航太與國防"},
    {"code": "XBI", "name": "Biotechnology", "sector": "Health Care", "zh": "生技製藥"},
    {"code": "KRE", "name": "Regional Banks", "sector": "Financials", "zh": "區域銀行"},
    {"code": "XHB", "name": "Homebuilders", "sector": "Consumer Discretionary", "zh": "房屋建商"},
    {"code": "XOP", "name": "Oil & Gas Exploration", "sector": "Energy", "zh": "油氣開採"},
    {"code": "XME", "name": "Metals & Mining", "sector": "Materials", "zh": "金屬礦業"},
    {"code": "URA", "name": "Nuclear & Uranium", "sector": "Utilities", "zh": "核電與鈾礦"},
    {"code": "BOTZ", "name": "Robotics & AI", "sector": "Industrials", "zh": "機器人與自動化"},
]

# US Liquid Leaders across all 11 GICS Sectors
# Tuple: (ticker, name, gics_sector, sub_industry, [themes])
US_CORE_STOCKS: list[tuple[str, str, str, str, list[str]]] = [
    # Technology
    ("NVDA", "NVIDIA", "Technology", "Semiconductors", ["AI Infrastructure", "Semiconductors"]),
    ("AVGO", "Broadcom", "Technology", "Semiconductors", ["AI Infrastructure", "Semiconductors"]),
    ("AMD", "AMD", "Technology", "Semiconductors", ["AI Infrastructure", "Semiconductors"]),
    ("TSM", "TSMC ADR", "Technology", "Semiconductors", ["AI Infrastructure", "Semiconductors"]),
    ("MU", "Micron", "Technology", "Semiconductors", ["AI Infrastructure", "Semiconductors"]),
    ("KLAC", "KLA Corp", "Technology", "Semiconductors", ["Semiconductors"]),
    ("LRCX", "Lam Research", "Technology", "Semiconductors", ["Semiconductors"]),
    ("AMAT", "Applied Materials", "Technology", "Semiconductors", ["Semiconductors"]),
    ("MRVL", "Marvell Tech", "Technology", "Semiconductors", ["AI Infrastructure", "Optical & Networking"]),
    ("ANET", "Arista Networks", "Technology", "Networking Hardware", ["AI Infrastructure", "Optical & Networking"]),
    ("COHR", "Coherent", "Technology", "Optical & Photonics", ["Optical & Networking", "AI Infrastructure"]),
    ("AAPL", "Apple", "Technology", "Consumer Hardware", []),
    ("MSFT", "Microsoft", "Technology", "Software & Cloud", ["AI Infrastructure"]),
    ("PLTR", "Palantir", "Technology", "Software & Cloud", ["AI Infrastructure", "Defense Tech"]),
    ("APP", "AppLovin", "Technology", "Software & Cloud", ["AI Infrastructure"]),
    ("NOW", "ServiceNow", "Technology", "Software & Cloud", []),
    ("ORCL", "Oracle", "Technology", "Software & Cloud", ["AI Infrastructure"]),
    ("PANW", "Palo Alto Networks", "Technology", "Cybersecurity", ["Cybersecurity"]),
    ("CRWD", "CrowdStrike", "Technology", "Cybersecurity", ["Cybersecurity"]),
    ("FTNT", "Fortinet", "Technology", "Cybersecurity", ["Cybersecurity"]),
    # Communication Services
    ("META", "Meta Platforms", "Communication Services", "Interactive Media", ["AI Infrastructure"]),
    ("GOOGL", "Alphabet", "Communication Services", "Interactive Media", ["AI Infrastructure"]),
    ("NFLX", "Netflix", "Communication Services", "Streaming & Media", []),
    ("SPOT", "Spotify", "Communication Services", "Streaming & Media", []),
    ("TMUS", "T-Mobile US", "Communication Services", "Telecom", []),
    ("DIS", "Walt Disney", "Communication Services", "Streaming & Media", []),
    # Consumer Discretionary
    ("AMZN", "Amazon", "Consumer Discretionary", "E-Commerce & Cloud", ["AI Infrastructure"]),
    ("TSLA", "Tesla", "Consumer Discretionary", "EV & Autonomous", ["Robotics & Automation"]),
    ("HD", "Home Depot", "Consumer Discretionary", "Home Improvement", []),
    ("BKNG", "Booking Holdings", "Consumer Discretionary", "Travel & Leisure", []),
    ("RCL", "Royal Caribbean", "Consumer Discretionary", "Travel & Leisure", []),
    ("MCD", "McDonald's", "Consumer Discretionary", "Restaurants", []),
    ("DHI", "D.R. Horton", "Consumer Discretionary", "Homebuilders", []),
    ("PHM", "PulteGroup", "Consumer Discretionary", "Homebuilders", []),
    # Financials
    ("JPM", "JPMorgan Chase", "Financials", "Diversified Banks", []),
    ("GS", "Goldman Sachs", "Financials", "Investment Banking", []),
    ("MS", "Morgan Stanley", "Financials", "Investment Banking", []),
    ("V", "Visa", "Financials", "Payments", []),
    ("MA", "Mastercard", "Financials", "Payments", []),
    ("BLK", "BlackRock", "Financials", "Asset Management", []),
    ("KKR", "KKR & Co", "Financials", "Asset Management", []),
    ("PGR", "Progressive", "Financials", "Insurance", []),
    ("HOOD", "Robinhood", "Financials", "Capital Markets", []),
    # Health Care
    ("LLY", "Eli Lilly", "Health Care", "Pharmaceuticals", ["GLP-1 & Biotech"]),
    ("UNH", "UnitedHealth", "Health Care", "Managed Care", []),
    ("ISRG", "Intuitive Surgical", "Health Care", "MedTech", ["Robotics & Automation"]),
    ("BSX", "Boston Scientific", "Health Care", "MedTech", []),
    ("VRTX", "Vertex Pharma", "Health Care", "Biotechnology", ["GLP-1 & Biotech"]),
    ("ABBV", "AbbVie", "Health Care", "Biotechnology", []),
    ("TMO", "Thermo Fisher", "Health Care", "Life Sciences", []),
    ("GILD", "Gilead Sciences", "Health Care", "Biotechnology", []),
    # Industrials
    ("GE", "GE Aerospace", "Industrials", "Aerospace & Defense", ["Defense Tech"]),
    ("GEV", "GE Vernova", "Industrials", "Power & Grid", ["Power & Nuclear", "AI Infrastructure"]),
    ("VRT", "Vertiv Holdings", "Industrials", "Power & Cooling", ["AI Infrastructure", "Power & Nuclear"]),
    ("ETN", "Eaton Corp", "Industrials", "Power & Grid", ["Power & Nuclear", "AI Infrastructure"]),
    ("CAT", "Caterpillar", "Industrials", "Machinery", []),
    ("LMT", "Lockheed Martin", "Industrials", "Aerospace & Defense", ["Defense Tech"]),
    ("RTX", "RTX Corp", "Industrials", "Aerospace & Defense", ["Defense Tech"]),
    ("AXON", "Axon Enterprise", "Industrials", "Defense & Security", ["Defense Tech"]),
    ("UBER", "Uber Technologies", "Industrials", "Mobility & Logistics", []),
    ("UNP", "Union Pacific", "Industrials", "Railroads", []),
    # Energy
    ("XOM", "Exxon Mobil", "Energy", "Integrated Oil & Gas", []),
    ("CVX", "Chevron", "Energy", "Integrated Oil & Gas", []),
    ("SLB", "Schlumberger", "Energy", "Oilfield Services", []),
    ("EOG", "EOG Resources", "Energy", "Oil & Gas Exploration", []),
    ("TRGP", "Targa Resources", "Energy", "Midstream Energy", ["Power & Nuclear"]),
    ("LNG", "Cheniere Energy", "Energy", "Midstream Energy", []),
    # Materials
    ("LIN", "Linde", "Materials", "Industrial Gases", []),
    ("SHW", "Sherwin-Williams", "Materials", "Specialty Chemicals", []),
    ("FCX", "Freeport-McMoRan", "Materials", "Metals & Mining", ["Copper & Gold"]),
    ("NEM", "Newmont", "Materials", "Metals & Mining", ["Copper & Gold"]),
    ("SCCO", "Southern Copper", "Materials", "Metals & Mining", ["Copper & Gold"]),
    ("NUE", "Nucor", "Materials", "Steel", []),
    # Consumer Staples
    ("COST", "Costco", "Consumer Staples", "Retail Staples", []),
    ("WMT", "Walmart", "Consumer Staples", "Retail Staples", []),
    ("PG", "Procter & Gamble", "Consumer Staples", "Household Products", []),
    ("KO", "Coca-Cola", "Consumer Staples", "Beverages", []),
    ("PM", "Philip Morris", "Consumer Staples", "Tobacco & Nicotine", []),
    # Utilities
    ("CEG", "Constellation Energy", "Utilities", "Nuclear & Power", ["Power & Nuclear", "AI Infrastructure"]),
    ("VST", "Vistra Corp", "Utilities", "Nuclear & Power", ["Power & Nuclear", "AI Infrastructure"]),
    ("NEE", "NextEra Energy", "Utilities", "Renewables & Grid", ["Power & Nuclear"]),
    ("SO", "Southern Company", "Utilities", "Regulated Electric", []),
    ("DUK", "Duke Energy", "Utilities", "Regulated Electric", []),
    # Real Estate
    ("EQIX", "Equinix", "Real Estate", "Data Center REITs", ["AI Infrastructure"]),
    ("DLR", "Digital Realty", "Real Estate", "Data Center REITs", ["AI Infrastructure"]),
    ("AMT", "American Tower", "Real Estate", "Tower REITs", []),
    ("PLD", "Prologis", "Real Estate", "Industrial REITs", []),
    ("WELL", "Welltower", "Real Estate", "Healthcare REITs", []),
]

# =============================================================================
# Global Cross-Asset Overview Symbols (Traditional Finance ONLY — Zero Crypto)
# =============================================================================
GLOBAL_ASSETS: list[dict[str, str]] = [
    # Equities
    {"symbol": "^GSPC", "id": "SPX", "name": "S&P 500", "group": "equities", "unit": "pts"},
    {"symbol": "^NDX", "id": "NDX", "name": "Nasdaq 100", "group": "equities", "unit": "pts"},
    {"symbol": "^DJI", "id": "DJI", "name": "Dow Jones", "group": "equities", "unit": "pts"},
    {"symbol": "^RUT", "id": "RUT", "name": "Russell 2000", "group": "equities", "unit": "pts"},
    {"symbol": "^TWII", "id": "TWII", "name": "台灣加權指數", "group": "equities", "unit": "pts"},
    {"symbol": "TPEX:TWOII", "id": "TWOII", "name": "台灣櫃買指數", "group": "equities", "unit": "pts"},
    {"symbol": "^N225", "id": "N225", "name": "日經 225", "group": "equities", "unit": "pts"},
    {"symbol": "^KS11", "id": "KOSPI", "name": "韓國 KOSPI", "group": "equities", "unit": "pts"},
    {"symbol": "^SOX", "id": "SOX", "name": "費城半導體", "group": "equities", "unit": "pts"},
    # Bonds & Rates (Official U.S. Treasury Yield Curve CSV + Yahoo TLT)
    {"symbol": "TREASURY:US2Y", "id": "US2Y", "name": "美債 2Y 殖利率", "group": "rates", "unit": "%"},
    {"symbol": "TREASURY:US10Y", "id": "US10Y", "name": "美債 10Y 殖利率", "group": "rates", "unit": "%"},
    {"symbol": "DERIVED:10Y2Y", "id": "US10Y2Y", "name": "10Y–2Y 利差", "group": "rates", "unit": "bps"},
    {"symbol": "TLT", "id": "TLT", "name": "長天期美債 (TLT)", "group": "rates", "unit": "USD"},
    # FX
    {"symbol": "DX-Y.NYB", "id": "DXY", "name": "美元指數 (DXY)", "group": "fx", "unit": "idx"},
    {"symbol": "TWD=X", "id": "USDTWD", "name": "USD / TWD", "group": "fx", "unit": "TWD"},
    {"symbol": "JPY=X", "id": "USDJPY", "name": "USD / JPY", "group": "fx", "unit": "JPY"},
    # Commodities
    {"symbol": "GC=F", "id": "GOLD", "name": "黃金 (COMEX)", "group": "commodities", "unit": "USD"},
    {"symbol": "SI=F", "id": "SILVER", "name": "白銀 (COMEX)", "group": "commodities", "unit": "USD"},
    {"symbol": "HG=F", "id": "COPPER", "name": "銅 (COMEX)", "group": "commodities", "unit": "USD"},
    {"symbol": "CL=F", "id": "CRUDE", "name": "WTI 原油", "group": "commodities", "unit": "USD"},
    # Risk Appetite Components
    {"symbol": "^VIX", "id": "VIX", "name": "VIX 波動率指數", "group": "risk", "unit": "idx"},
    {"symbol": "RATIO:HYG/LQD", "id": "HYG_LQD", "name": "高收益債 / 投資級債", "group": "risk", "unit": "ratio"},
    {"symbol": "RATIO:IWM/SPY", "id": "IWM_SPY", "name": "小型股 / 大型股", "group": "risk", "unit": "ratio"},
    {"symbol": "RATIO:RSP/SPY", "id": "RSP_SPY", "name": "等權重 / 市值加權", "group": "risk", "unit": "ratio"},
    {"symbol": "RATIO:XLY/XLP", "id": "XLY_XLP", "name": "景氣循環 / 防禦板塊", "group": "risk", "unit": "ratio"},
]

# Helper ETFs required for ratio calculations & benchmarks
EXTRA_BENCHMARK_SYMBOLS: list[str] = [
    "SPY", "QQQ", "DIA", "IWM", "RSP", "HYG", "LQD", "TLT",
]
