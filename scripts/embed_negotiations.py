"""把黨團協商結論轉成向量，經 agent_embedding（bge-m3）寫進 Cassandra 的 chunks_dense。

    python scripts/embed_negotiations.py                 # 全部（重跑會覆蓋同一筆）
    python scripts/embed_negotiations.py --since 2026-01-01  # 只做 updated_at 之後改過的

agent_id = ly_negotiations；doc_id = ly-negotiation-<negotiation_id>；
chunk_id = ly-neg-<negotiation_id>-<n>。每段開頭都帶日期、主題、主持人，查到一段也知道是哪一次協商。
決定事項是空的（結論貼成圖片）就跳過。
"""
import argparse
import json
import ssl
import sys
import time
import urllib.parse
import urllib.request

sys.path.insert(0, __file__.rsplit("scripts", 1)[0] + "scripts")
from import_proceedings import connect  # noqa: E402

AGENT_ID = "ly_negotiations"
MAX_CHARS = 1000  # 一段最多幾字（不含開頭）；bge-m3 一段 8K token，這樣檢索比較準

CTX = ssl.create_default_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE  # agent_embedding 用內網自簽憑證


def split_body(text):
    """依段落切，每段不超過 MAX_CHARS；單一段落太長就硬切。"""
    parts, cur = [], ""
    for para in text.replace("\r", "").split("\n"):
        para = para.strip()
        if not para:
            continue
        while len(para) > MAX_CHARS:
            if cur:
                parts.append(cur)
                cur = ""
            parts.append(para[:MAX_CHARS])
            para = para[MAX_CHARS:]
        if cur and len(cur) + len(para) + 1 > MAX_CHARS:
            parts.append(cur)
            cur = ""
        cur = f"{cur}\n{para}" if cur else para
    if cur:
        parts.append(cur)
    return parts


def header(on, topic, chairs):
    h = "立法院黨團協商結論"
    if on:
        h += f"｜{on.isoformat()}"
    if topic:
        h += f"｜主題：{topic}"
    if chairs:
        h += f"｜主持：{'、'.join(chairs)}"
    return h


def call(base, method, path, body=None, timeout=900):
    data = json.dumps(body).encode() if body is not None else None
    for attempt in range(4):  # 偶爾會有 SSL 連線錯誤，重試幾次
        req = urllib.request.Request(base + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
                return json.load(r)
        except (OSError, ssl.SSLError) as e:  # URLError 也是 OSError
            if attempt == 3:
                raise
            print(f"  {method} {path.split('?')[0]} 失敗（{e}），{5 * (attempt + 1)} 秒後重試", flush=True)
            time.sleep(5 * (attempt + 1))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="https://192.168.50.104:8502")
    ap.add_argument("--since", help="只做 updated_at 在這天之後的（YYYY-MM-DD）")
    a = ap.parse_args()

    sql = """SELECT negotiation_id, negotiated_on, topic, chairs, decisions
             FROM proceedings.negotiations WHERE council_code = 'ly' AND decisions <> ''"""
    args = []
    if a.since:
        sql += " AND updated_at >= %s"
        args.append(a.since)
    sql += " ORDER BY negotiation_id"
    with connect() as conn:
        rows = conn.execute(sql, args).fetchall()

    t0 = time.time()
    chunks_done = chars = 0
    for i, (nid, on, topic, chairs, decisions) in enumerate(rows, 1):
        h = header(on, topic, chairs)
        items = [{"chunk_id": f"ly-neg-{nid}-{n}", "text": f"{h}\n{body}"}
                 for n, body in enumerate(split_body(decisions))]
        doc = f"ly-negotiation-{nid}"
        q = urllib.parse.urlencode({"agent_id": AGENT_ID, "doc_id": doc})
        call(a.base, "DELETE", f"/api/chunks?{q}")  # 先刪舊的，內容變短時不留多餘的段
        for it in items:  # 一段送一次：.201 的 bge-m3 用 CPU，一次送多段會超過服務的 30 秒逾時
            r = call(a.base, "POST", "/api/upsert", {"agent_id": AGENT_ID, "doc_id": doc, "chunks": [it]})
            chunks_done += r.get("upserted", 0)
        chars += sum(len(it["text"]) for it in items)
        if i % 20 == 0 or i == len(rows):
            el = time.time() - t0
            print(f"{time.strftime('%H:%M:%S')} {i}/{len(rows)} 筆、{chunks_done} 段、{chars} 字；"
                  f"已 {el / 60:.1f} 分，約剩 {el / i * (len(rows) - i) / 60:.1f} 分", flush=True)
    print(f"結束：{len(rows)} 筆協商結論、{chunks_done} 段（{(time.time() - t0) / 60:.1f} 分）")


if __name__ == "__main__":
    main()
