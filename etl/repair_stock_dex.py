"""Repair incomplete Stock Dex snapshot without refreshing prices or inventing events.

Only missing profiles are reconstructed from the published compact index and
existing curated research; valid records and event histories are preserved.
Run on restore and publish so Pages also works before the next market ETL.
"""
from __future__ import annotations
import json
from collections import defaultdict
from pathlib import Path
from datetime import datetime, timezone
from .stock_dex import DEX_DIR, SITE_DATA, CURATED_PATH, NUM_SHARDS, shard_for_code

def read(path, default=None):
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))

def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    tmp.replace(path)

def repair():
    curated = (read(CURATED_PATH, {}) or {}).get("profiles", {})
    stamp = datetime.now(timezone.utc).isoformat()
    stats, all_members, concept_meta = {}, defaultdict(list), {}
    for market in ("tw", "us"):
        idx = read(DEX_DIR / "index" / f"{market}.json")
        if not idx:
            continue
        rows = idx["items"]
        latest = read(SITE_DATA / f"latest_{market}.json", {}) or {}
        live = {str(s["code"]): s for s in latest.get("stocks", [])}
        concepts = (read(SITE_DATA / f"concepts_{market}.json", {}) or {}).get("concepts", [])
        by_name = {c["name"]: c for c in concepts if c.get("name") and c.get("concept_id")}
        concept_meta.update({c["concept_id"]: c for c in by_name.values()})
        paths = [DEX_DIR / "profiles" / market / f"s{i}.json" for i in range(NUM_SHARDS)]
        shards = [read(p, {}) for p in paths]
        changed = set(i for i,p in enumerate(paths) if not p.exists())
        rebuilt = 0
        for it in rows:
            code = str(it["c"])
            s = shard_for_code(code)
            if it.get("sh", s) != s:
                raise ValueError(f"Index shard mismatch: {market}:{code}")
            cur = curated.get(f"{market}:{code}", {})
            themes = []
            for name in it.get("t", []):
                c = by_name.get(name)
                cid = c["concept_id"] if c else "index-theme:" + name
                themes.append({"id": cid, "name": name, "name_en": c.get("name_en", "") if c else ""})
                all_members[cid].append({"market": market, "code": code, "name": it["n"], "rs": live.get(code, {}).get("rs")})
            if code in shards[s] and shards[s][code].get("summary_zh"):
                continue
            sector, sub = it.get("s") or "未分類", it.get("sub") or ""
            base = f"{it.get('ne') or it['n']}（{code}）列於 {it.get('ex') or market.upper()}，Market Radar 分類為「{sector}」"
            if sub and sub != sector:
                base += f"／「{sub}」"
            base += "。"
            if it.get("t"):
                base += "關聯題材：" + "、".join(it["t"][:5]) + "。"
            base += "此為既有市場索引的基本資料，尚未完成深度業務研究。"
            official = f"https://www.sec.gov/edgar/search/#/q={code}" if market == "us" else f"https://mops.twse.com.tw/mops/web/t146sb05?co_id={code}"
            shards[s][code] = dict(uid=f"{market}:{code}", market=market, code=code, name=it["n"],
                full_name=it.get("ne") or it["n"], name_en=cur.get("name_en") or it.get("ne") or "",
                exchange=it.get("ex",""), official_sector=sector, sub_industry=sub,
                sector_visual=cur.get("sector_visual") or it.get("v") or "default-market",
                profile_tier="curated" if cur.get("summary_zh") else "index_recovered",
                summary_zh=cur.get("summary_zh") or base, products=cur.get("products", []),
                supply_chain_role=cur.get("supply_chain_role",""), end_markets=cur.get("end_markets",[]),
                themes=themes, aliases=list(dict.fromkeys(it.get("a",[])+cur.get("aliases",[]))),
                website=cur.get("website",""), ir_url=cur.get("ir_url") or official, filing_url=official,
                research_notes=cur.get("research_notes"), data_sources=["Market Radar published index"]+ 
                (["Stock Dex curated research"] if cur.get("summary_zh") else []),
                updated_at=stamp[:10])
            rebuilt += 1
            changed.add(s)
        for i in changed:
            write(paths[i], shards[i])
        # Keep event history intact. Missing event shards have no verified records.
        for i in range(NUM_SHARDS):
            ep=DEX_DIR / "events" / market / f"s{i}.json"
            if not ep.exists():
                write(ep,{})
        missing=[it["c"] for it in rows if str(it["c"]) not in shards[shard_for_code(str(it["c"]))]]
        if missing:
            raise ValueError(f"{market}: {len(missing)} index entries missing profiles")
        stats[market]={"index_count":len(rows),"reconstructed":rebuilt,"profile_shards":len(paths),
                       "curated":sum(shards[shard_for_code(str(it["c"]))][str(it["c"])].get("profile_tier")=="curated" for it in rows)}
    if not stats:
        print("Stock Dex index not present; repair skipped")
        return
    themes_dir=DEX_DIR/"themes"
    if not (themes_dir/"theme-index.json").exists() or not (themes_dir/"theme-members.json").exists():
        themes=[]
        for cid, members in all_members.items():
            members.sort(key=lambda r: (r["rs"] is not None,r["rs"] or 0),reverse=True)
            c=concept_meta.get(cid,{})
            themes.append({"theme_id":cid,"market":"cross" if cid.startswith("index-theme:") else cid.split(":")[0],
                           "name":c.get("name") or cid.removeprefix("index-theme:"),"name_en":c.get("name_en",""),
                           "category":c.get("category",""),"aliases":c.get("aliases",[]),"member_count":len(members),
                           "avg_rs":c.get("avg_rs"),"rs_delta_5d":c.get("rs_delta_5d"),"state":c.get("state","")})
        if not (themes_dir/"theme-index.json").exists():
            write(themes_dir/"theme-index.json",{"schema_version":"stock_dex_themes_v1.0","sector_dex_ready":False,"updated_at":stamp,"count":len(themes),"themes":themes})
        if not (themes_dir/"theme-members.json").exists():
            write(themes_dir/"theme-members.json",{"schema_version":"stock_dex_theme_members_v1.0","updated_at":stamp,"members":all_members})
    manifest=read(DEX_DIR/"manifest.json",{}) or {}
    if any(v["reconstructed"] for v in stats.values()) or not manifest.get("profile_integrity"):
        manifest["profile_integrity"]={"checked_at":stamp,"markets":stats}
        write(DEX_DIR/"manifest.json",manifest)
    print("Stock Dex integrity:",json.dumps(stats,ensure_ascii=False))

if __name__=="__main__":
    repair()
