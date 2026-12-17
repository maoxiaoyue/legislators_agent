"""把立法院公報全文轉成向量，經 agent_embedding（bge-m3）寫進 Cassandra 的 chunks_dense。

    python scripts/embed_gazette.py                          # 2026 年起的公報；做過且內容沒變的跳過
    python scripts/embed_gazette.py --from 2025-01-01 --to 2025-12-31
    python scripts/embed_gazette.py --limit 3                # 只做 3 份（試跑）

公報一份常有數萬字，.201 的 bge-m3 用 CPU，2026 年全年（約 960 份、5,400 萬字）要跑好幾天，
所以每做完一份就記進 data/raw/import_state/embed_gazette.json（document_id → 內容雜湊）；
中斷後重跑會接著做，內容變了的會重做。

agent_id = ly_gazette；doc_id = ly-gazette-<document_id>；chunk_id = ly-gaz-<document_id>-<n>。
每段開頭都帶「立法院公報｜日期｜第一行（會議名稱）」，查到一段也知道是哪一份公報。
"""
import argparse
import hashlib
import json
import pathlib
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, __file__.rsplit("scripts", 1)[0] + "scripts")
from embed_negotiations import call, split_body  # noqa: E402
from import_proceedings import STATE_DIR, connect  # noqa: E402

AGENT_ID = "ly_gazette"


def header(on, text):
    first = next((ln.strip() for ln in text.splitlines() if ln.strip()), "")
    h = "立法院公報"
    if on:
        h += f"｜{on.isoformat()}"
    if first:
        h += f"｜{first[:60]}"
    return h


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="https://192.168.50.104:8502")
    ap.add_argument("--from", dest="since", default="2026-01-01", help="公報日期起（含）")
    ap.add_argument("--to", dest="until", help="公報日期迄（含）")
    ap.add_argument("--limit", type=int, help="最多做幾份（試跑用）")
    ap.add_argument("--workers", type=int, default=1, help="同時送幾段")
    a = ap.parse_args()

    state_path = pathlib.Path(STATE_DIR) / "embed_gazette.json"
    done = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else {}

    sql = """SELECT document_id, document_date, coalesce(content_sha256, md5(content_text)), length(content_text)
             FROM proceedings.documents
             WHERE council_code = 'ly' AND source_key LIKE 'file:%%' AND content_text IS NOT NULL AND document_date >= %s"""
    args = [a.since]
    if a.until:
        sql += " AND document_date <= %s"
        args.append(a.until)
    sql += " ORDER BY document_date DESC, document_id"  # 新的先做
    with connect() as conn:
        rows = [r for r in conn.execute(sql, args).fetchall() if done.get(str(r[0])) != r[2]]
    if a.limit:
        rows = rows[:a.limit]
    total_chars = sum(r[3] for r in rows)
    print(f"{time.strftime('%m-%d %H:%M:%S')} 公報向量：要做 {len(rows)} 份、{total_chars} 字"
          f"（已做過 {len(done)} 份）", flush=True)

    t0 = time.time()
    chars = chunks_done = 0
    pool = ThreadPoolExecutor(a.workers)
    for i, (did, on, sha, n_chars) in enumerate(rows, 1):
        with connect() as conn:
            text = conn.execute("SELECT content_text FROM proceedings.documents WHERE document_id = %s",
                                (did,)).fetchone()[0]
        h = header(on, text)
        doc = f"ly-gazette-{did}"
        items = [{"chunk_id": f"ly-gaz-{did}-{n}", "text": f"{h}\n{body}"} for n, body in enumerate(split_body(text))]
        call(a.base, "DELETE", "/api/chunks?" + urllib.parse.urlencode({"agent_id": AGENT_ID, "doc_id": doc}))
        # 一段送一次：CPU 上一次送多段會超過服務的 30 秒逾時
        results = pool.map(lambda it: call(a.base, "POST", "/api/upsert",
                                           {"agent_id": AGENT_ID, "doc_id": doc, "chunks": [it]}), items)
        chunks_done += sum(r.get("upserted", 0) for r in results)
        chars += n_chars
        done[str(did)] = sha
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        tmp = state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(done), encoding="utf-8")
        tmp.replace(state_path)
        el = time.time() - t0
        left = el / chars * (total_chars - chars) if chars else 0
        print(f"{time.strftime('%m-%d %H:%M:%S')} {i}/{len(rows)} 份（{on}，{len(items)} 段）；"
              f"累計 {chunks_done} 段、{chars} 字、{chars / el:.0f} 字/秒；約剩 {left / 3600:.1f} 小時", flush=True)
    print(f"結束：{len(rows)} 份公報、{chunks_done} 段（{(time.time() - t0) / 3600:.1f} 小時）")


if __name__ == "__main__":
    main()
