# Market Radar V1.0｜傳統金融市場強弱與資金輪動觀測系統

> 獨立運作、零日常 LLM Token 消耗的傳統金融研究終端（專注台股、美股與全球跨資產，不含加密貨幣與 AI 型態買賣訊號）。

## 核心定位與架構原則

- **完全自主運作**：每日收盤後由 **GitHub Actions + Python + SQLite 增量快取** 自動下載、計算並封裝 Point-in-Time 靜態 JSON 快照，即使不開啟任何 AI 工具也能長期穩定運作。
- **零日常 LLM 成本**：Daily Market Brief、板塊輪動狀態機、自訂四象限（Custom RRG）與資料完整性檢查全數由確定性 Python 程式產生。
- **台美股分開排程與夏令時間處理**：
  - `update-tw.yml`：台灣收盤後（14:15 TST）與三大法人 `T86` 公布後（16:45 TST）自動執行。
  - `update-us.yml`：透過 Python `ZoneInfo("America/New_York")` 自動判斷夏令／冬令時間（EDT/EST），於美股收盤後更新美股與全球跨資產。
  - `backfill.yml`：支援手動補抓歷史交易日或強制重置還原價（分割／除權息）。
- **防偏誤與防未來資訊洩漏**：
  - 價格報酬與 RS 使用還原收盤價（Adjusted Close），自動偵測分割／除權息因子跳動並重抓。
  - 成交額占比嚴格區分正式互斥板塊（加總 = 100%）與可重疊概念族群（獨立計算不重複相加）。
  - Market Replay 嚴格依據 Point-in-Time 快照呈現，絕不使用選定日期之後才產生的資訊。

## 資料來源（免費且公開）

| 市場 | 資料來源 | 用途 |
| :--- | :--- | :--- |
| **台股官方** | TWSE OpenAPI (`STOCK_DAY_ALL`, `t187ap03_L`, `T86`) + TPEx OpenAPI (`tpex_mainboard_daily_close_quotes`, `mopsfin_t187ap03_O`, `tpex_index`) | 全市場上市櫃實際收盤、真實成交金額占比、三大法人買賣超、櫃買指數 |
| **台美股歷史 1D/1H** | Yahoo Finance Chart v8（含增量快取與自動重試） | 還原日線（RS 1–99、均線廣度、52W 高低點）與 1H K 線圖牆 |
| **美國公債殖利率** | U.S. Department of the Treasury Daily Yield Curve CSV | 精確美國 2Y / 10Y 公債殖利率與 10Y–2Y 利差 |
| **全球跨資產** | Yahoo Finance v8（指數、FX、商品、VIX、SPDR 11 大板塊 ETF 與比值） | Market Overview 跨資產與風險偏好面板 |

## 本地執行方式

```bash
# 完整執行台股、美股與全球跨資產 ETL（自動建立 SQLite 快取與 site/data/ 分片 JSON）
python3 -m etl.run_pipeline --market all --backfill-days 60

# 僅更新台股（增量模式）
python3 -m etl.run_pipeline --market tw

# 僅更新美股（增量模式）
python3 -m etl.run_pipeline --market us

# 啟動本地靜態預覽
python3 -m http.server 8765 --directory site
```
