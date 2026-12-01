#!/usr/bin/env python3
"""End-to-end drill against a running server.

Covers the full-cache scenario and the reconnection scenario: a cut leaves old
copies behind, the link is restored, retransmit/receive only sees copies queued
during the new online period, and late release afterwards delivers only the old
copies without double-assembling anything.

Usage: python3 scripts/e2e_drill.py [base_url]
"""

import hashlib
import io
import json
import os
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("BASE_URL", "http://127.0.0.1:8000")
PAYLOAD = bytes(range(256)) * 48  # 12288 bytes
PIECE = 512  # 24 fragments
CAP = 3


def post(path, body):
    req = urllib.request.Request(
        BASE + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as res:
        return json.loads(res.read())


def get(path):
    with urllib.request.urlopen(BASE + path, timeout=10) as res:
        return res.read()


def upload():
    boundary = "----drillboundary42"
    parts = []
    parts.append(f"--{boundary}\r\nContent-Disposition: form-data; name=\"cache_cap\"\r\n\r\n{CAP}\r\n".encode())
    parts.append(f"--{boundary}\r\nContent-Disposition: form-data; name=\"piece_size\"\r\n\r\n{PIECE}\r\n".encode())
    parts.append(
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"e2e.bin\"\r\n"
        f"Content-Type: application/octet-stream\r\n\r\n".encode()
        + PAYLOAD
        + b"\r\n"
    )
    parts.append(f"--{boundary}--\r\n".encode())
    req = urllib.request.Request(
        BASE + "/api/session",
        data=b"".join(parts),
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as res:
        return json.loads(res.read())["state"]


def check(label, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"[{status}] {label} {detail}")
    if not cond:
        raise SystemExit(1)


print(f"== 上传 {len(PAYLOAD)} 字节，{len(PAYLOAD)//PIECE} 片，乱序缓存上限 {CAP} ==")
state = upload()
pid = state["session"]["id"]
print(f"会话 {pid}，自动校验 SHA-256 {state['session']['sha256'][:16]}…")

# 1. 乱序片填满缓存（缺口在 #0）
for seq in (1, 2, 3):
    post("/api/dispatch", {"link": "A", "seq": seq})
    post("/api/arrive", {"link": "A", "seq": seq})
state = json.loads(get("/api/state"))["state"]
check("乱序缓存填满", state["receiver"]["cache_count"] == CAP,
      f"{state['receiver']['cache_count']}/{CAP}，等待缺口 #{state['receiver']['rcv_next']}")

# 2. 满缓存时非缺口片段被拒
post("/api/dispatch", {"link": "B", "seq": 6})
post("/api/arrive", {"link": "B", "seq": 6})
state = json.loads(get("/api/state"))["state"]
check("满缓存拒绝非缺口片段", state["receiver"]["cache_rejected"] == 1)

# 3. 正好补缺口的 #0 在满缓存时被收下，并一次排出 #1/#2/#3
post("/api/dispatch", {"link": "B", "seq": 0})
post("/api/arrive", {"link": "B", "seq": 0})
state = json.loads(get("/api/state"))["state"]
check("满缓存仍收下补缺口片段", state["ack"]["data_ack_pieces"] == 4,
      f"连续 {state['ack']['data_ack_pieces']} 片，缓存 {state['receiver']['cache_count']}")

# 4. 其余片段全部扔到 A，然后断链
remaining = list(range(4, len(PAYLOAD) // PIECE))
for seq in remaining:
    post("/api/dispatch", {"link": "A", "seq": seq})
post("/api/link", {"link": "A", "up": False})
state = json.loads(get("/api/state"))["state"]
check("断链后旧副本保留", state["ack"]["links"]["A"]["late_count"] == len(remaining),
      f"待放行 {state['ack']['links']['A']['late_count']} 片")
check("断链后正常在途清零", state["ack"]["links"]["A"]["inflight_count"] == 0)
check("发送端保留未确认片段", state["sender"]["retained_count"] == len(remaining),
      f"保留 {state['sender']['retained_seqs'][:3]}…")

# 5. 恢复 A：旧副本仍在，但正常收发不碰它们
post("/api/link", {"link": "A", "up": True})
state = json.loads(get("/api/state"))["state"]
check("恢复后旧副本仍保留", state["ack"]["links"]["A"]["late_count"] == len(remaining))
check("恢复后正常在途为空", state["ack"]["links"]["A"]["inflight_count"] == 0)

# 5a. 恢复后普通“到达”不得消费旧副本
try:
    post("/api/arrive", {"link": "A"})
    raise SystemExit("普通到达错误地消费了旧副本")
except urllib.error.HTTPError as exc:
    check("普通到达不取旧副本", exc.code == 409, f"HTTP {exc.code}")
state = json.loads(get("/api/state"))["state"]
check("普通到达后旧副本仍在", state["ack"]["links"]["A"]["late_count"] == len(remaining))

# 5b. 恢复后补送：旧副本不得挡住同片重发
post("/api/retransmit", {"link": "both"})
state = json.loads(get("/api/state"))["state"]
live = set(state["ack"]["links"]["A"]["inflight_seqs"]) | set(
    state["ack"]["links"]["B"]["inflight_seqs"]
)
check("恢复后补送覆盖全部未确认片", live == set(remaining),
      f"在途 {sorted(live)[:3]}… 共 {len(live)} 片")
check("补送不消耗旧副本", state["ack"]["links"]["A"]["late_count"] == len(remaining))

# 5c. 用普通“到达”收新副本；乱序缓存上限会拒绝一部分乱序片，按需补送。
#     旧副本全程不参与，也不被普通到达消费。
for _ in range(len(remaining) * 2 + 4):
    for lid in ("A", "B"):
        while True:
            link_state = json.loads(get("/api/state"))["state"]["ack"]["links"][lid]
            if not link_state["inflight_count"]:
                break
            post("/api/arrive", {"link": lid})
    state = json.loads(get("/api/state"))["state"]
    if state["session"]["complete"]:
        break
    post("/api/retransmit", {"link": "both"})
state = json.loads(get("/api/state"))["state"]
check("新副本收完后完成", state["session"]["complete"] is True)
check("发送端全部释放", state["sender"]["retained_count"] == 0)
check("到达前旧副本未被普通到达消费", state["ack"]["links"]["A"]["late_count"] == len(remaining))
arrivals_before_late = state["receiver"]["arrivals"]

# 6. 恢复后仍可迟到放行：只取旧副本，按原投递顺序，不重复拼入
post("/api/release_inflight", {"link": "A"})
state = json.loads(get("/api/state"))["state"]
check("恢复后可迟到放行", state["ack"]["links"]["A"]["late_count"] == 0)
check("迟到放行计入子流确认",
      state["receiver"]["arrivals"] == arrivals_before_late + len(remaining))
check("迟到副本不推进数据级确认", state["ack"]["data_ack_bytes"] == len(PAYLOAD))
check("迟到副本被丢弃",
      state["receiver"]["duplicates_ignored"] >= len(remaining),
      f"丢弃 {state['receiver']['duplicates_ignored']}（含补送重复）")
check("同一片只拼入一次", len(state["pieces"]) == len(PAYLOAD) // PIECE)

# 7. 下载与原文逐字节一致
body = get("/download")
check("下载内容一致", body == PAYLOAD, f"sha256={hashlib.sha256(body).hexdigest()[:16]}…")
print("\n全部检查通过 ✅")
