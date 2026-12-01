"""In-memory MPTCP-style multi-path upload drill.

Two acknowledgement levels are modelled:

* Subflow ACK: a fragment arrived over a particular simulated link.  It does
  not release the sender's copy.
* Data ACK: every byte before the offset has arrived.  Only this cumulative
  acknowledgement releases sender-retained fragments.

The receiver buffers out-of-order fragments up to a fragment-count limit.  A
fragment that exactly fills the current gap is always accepted, even while the
out-of-order cache is full, so the data-level ACK can advance and drain it.
"""

from __future__ import annotations

import hashlib
import threading
import uuid
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Deque, Dict, List, Optional

DEFAULT_PIECE_SIZE = 4096
DEFAULT_MAX_FILE_BYTES = 1024 * 1024
MIN_CACHE_LIMIT = 0
MAX_CACHE_LIMIT = 256
MAX_PIECES = 512
MAX_EVENTS = 300
LINK_IDS = ("A", "B")


class DrillError(Exception):
    """An action that cannot be applied in the current drill state."""

    def __init__(self, message: str, status: int = 409):
        super().__init__(message)
        self.message = message
        self.status = status


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _clean_file_name(name: Optional[str]) -> str:
    base = (name or "").replace("\\", "/").rsplit("/", 1)[-1].strip()
    if not base:
        return "upload.bin"
    return base[:160]


@dataclass
class Piece:
    seq: int
    start: int
    end: int
    data: bytes
    sends: int = 0
    subflow_acks: int = 0
    ack_links: Dict[str, int] = field(default_factory=lambda: {"A": 0, "B": 0})
    last_link: Optional[str] = None
    late_copies: int = 0


@dataclass
class Attempt:
    seq: int
    link: str
    number: int
    epoch: int = 0


@dataclass
class LinkState:
    link_id: str
    up: bool = True
    # Fragments queued during the current online period.  Only these count as
    # "normal in-flight" for dispatch / retransmit / arrive.
    inflight: Deque[Attempt] = field(default_factory=deque)
    # Copies that were still queued when the link was cut.  They survive every
    # later cut/restore cycle and are only drained by an explicit late release.
    # Entries are kept in send order; consecutive entries tagged with the same
    # ``epoch`` form one cut's batch.
    late: Deque[Attempt] = field(default_factory=deque)
    # seq -> number of copies in ``late``; keeps piece-state lookups O(1) so
    # ordinary operations do not scan the (potentially large) late queue.
    late_counts: Dict[int, int] = field(default_factory=dict)
    epoch: int = 0
    delivered: int = 0
    highest_seq: Optional[int] = None
    duplicate_arrivals: int = 0
    bytes_delivered: int = 0


class DrillSession:
    """A single upload drill.  All public methods are serialised by a lock."""

    def __init__(
        self,
        file_name: str,
        data: bytes,
        cache_cap: int = 8,
        piece_size: int = DEFAULT_PIECE_SIZE,
    ):
        if not data:
            raise DrillError("文件为空，无法演练", 400)
        try:
            cache_cap = int(cache_cap)
        except (TypeError, ValueError):
            raise DrillError("乱序缓存上限必须是整数", 400) from None
        if not MIN_CACHE_LIMIT <= cache_cap <= MAX_CACHE_LIMIT:
            raise DrillError(
                f"乱序缓存上限需在 {MIN_CACHE_LIMIT}–{MAX_CACHE_LIMIT} 片之间", 400
            )
        try:
            piece_size = int(piece_size)
        except (TypeError, ValueError):
            raise DrillError("片长必须是整数", 400) from None
        if piece_size <= 0:
            raise DrillError("片长必须为正数", 400)
        if -(-len(data) // piece_size) > MAX_PIECES:
            raise DrillError(
                f"片数超过上限 {MAX_PIECES}（当前每片 {piece_size} 字节），请增大每片字节",
                400,
            )

        self.id = uuid.uuid4().hex[:12]
        self.file_name = _clean_file_name(file_name)
        self.data = bytes(data)
        self.file_size = len(self.data)
        self.sha256 = hashlib.sha256(self.data).hexdigest()
        self.piece_size = piece_size
        self.pieces: List[Piece] = []
        for seq, start in enumerate(range(0, self.file_size, self.piece_size)):
            self.pieces.append(
                Piece(
                    seq=seq,
                    start=start,
                    end=min(start + self.piece_size, self.file_size),
                    data=self.data[start : start + self.piece_size],
                )
            )
        self.piece_count = len(self.pieces)
        self.cache_cap = cache_cap
        self.created_at = _utc_now()
        self.completed_at: Optional[str] = None

        self.links: Dict[str, LinkState] = {lid: LinkState(lid) for lid in LINK_IDS}
        self.rcv_next = 0
        self.data_ack = 0
        self.cache: "OrderedDict[int, bytes]" = OrderedDict()
        self.chunks: List[bytes] = []
        self.duplicates_ignored = 0
        self.cache_rejected = 0
        self.arrivals = 0
        self.events: Deque[dict] = deque(maxlen=MAX_EVENTS)
        self._event_seq = 0
        self._lock = threading.RLock()
        self._log("session", f"创建演练：{self.file_name}，{self.piece_count} 片，缓存上限 {cache_cap} 片")

    # ------------------------------------------------------------------ utils
    def _log(self, kind: str, message: str, link: Optional[str] = None,
             seq: Optional[int] = None, level: str = "info") -> None:
        self._event_seq += 1
        self.events.appendleft(
            {
                "id": self._event_seq,
                "at": _utc_now(),
                "kind": kind,
                "message": message,
                "link": link,
                "seq": seq,
                "level": level,
            }
        )

    def _check_link(self, link: str) -> LinkState:
        if link not in self.links:
            raise DrillError(f"未知链路 {link!r}", 400)
        return self.links[link]

    def _check_seq(self, seq: int) -> Piece:
        try:
            seq = int(seq)
        except (TypeError, ValueError):
            raise DrillError("片号必须是整数", 400) from None
        if not 0 <= seq < self.piece_count:
            raise DrillError(f"片号需在 0–{self.piece_count - 1} 之间", 400)
        return self.pieces[seq]

    def _inflight_seqs(self, link: str) -> List[int]:
        return [a.seq for a in self.links[link].inflight]

    def _late_has(self, link: str, seq: int) -> bool:
        return self.links[link].late_counts.get(seq, 0) > 0

    def _late_push(self, link: str, attempt: Attempt) -> None:
        st = self.links[link]
        st.late.append(attempt)
        st.late_counts[attempt.seq] = st.late_counts.get(attempt.seq, 0) + 1

    def _late_pop(self, link: str) -> Attempt:
        st = self.links[link]
        attempt = st.late.popleft()
        left = st.late_counts.get(attempt.seq, 0) - 1
        if left > 0:
            st.late_counts[attempt.seq] = left
        else:
            st.late_counts.pop(attempt.seq, None)
        return attempt

    # ------------------------------------------------------------- sender ops
    def dispatch(self, link: str, seq: Optional[int] = None) -> dict:
        """Place a fragment on a link's in-flight queue (sender side)."""
        with self._lock:
            st = self._check_link(link)
            if not st.up:
                raise DrillError(f"链路 {link} 已断开，不能发送新片段")
            if seq is None:
                inflight = set(self._inflight_seqs(link))
                seq = next(
                    (
                        p.seq
                        for p in self.pieces
                        if p.end > self.data_ack and p.seq not in inflight
                    ),
                    None,
                )
                if seq is None:
                    raise DrillError(f"链路 {link} 上没有可再发送的片段")
            piece = self._check_seq(seq)
            if piece.end <= self.data_ack:
                raise DrillError(f"片段 #{piece.seq} 已被数据级确认，发送端已释放")
            if any(a.seq == piece.seq for a in st.inflight):
                raise DrillError(f"片段 #{piece.seq} 已在链路 {link} 的在途队列中")

            piece.sends += 1
            piece.last_link = link
            st.inflight.append(
                Attempt(seq=piece.seq, link=link, number=piece.sends, epoch=st.epoch)
            )
            self._log(
                "dispatch",
                f"发送端：片段 #{piece.seq} → 链路 {link}（第 {piece.sends} 次发送，在途）",
                link,
                piece.seq,
            )
            return self.snapshot()

    def set_link(self, link: str, up: bool) -> dict:
        with self._lock:
            st = self._check_link(link)
            up = bool(up)
            if st.up == up:
                self._log("link", f"链路 {link} 已经是{'在线' if up else '断开'}状态", link)
                return self.snapshot()
            st.up = up
            if up:
                # A new online period: the normal in-flight queue starts empty.
                # Copies left over from earlier periods stay in ``late``.
                st.epoch += 1
                self._log(
                    "link",
                    f"链路 {link} 恢复在线；待放行旧副本 {len(st.late)} 片仍保留，"
                    f"可随时“迟到放行”",
                    link,
                    level="good",
                )
            else:
                # Freeze the current online-period queue as old copies.  Every
                # cut leaves an independent, ordered batch behind; ordinary
                # sending never scans them again.
                moved = len(st.inflight)
                while st.inflight:
                    self._late_push(link, st.inflight.popleft())
                self._log(
                    "link",
                    f"链路 {link} 断开，停止新发送；本次在途 {moved} 片转入待放行，"
                    f"累计待放行 {len(st.late)} 片",
                    link,
                    level="warn",
                )
            return self.snapshot()

    def retransmit(self, link: Optional[str] = None) -> dict:
        """Send every fragment not yet covered by the data ACK.

        ``link`` may be ``"A"``, ``"B"`` or ``None``/``"both"``.  With both
        links online, missing fragments are spread round-robin; a fragment is
        never queued twice on the same link.
        """
        with self._lock:
            if link in (None, "both"):
                targets = [lid for lid, st in self.links.items() if st.up]
                if not targets:
                    raise DrillError("两条链路都已断开，无法补送")
            else:
                st = self._check_link(link)
                if not st.up:
                    raise DrillError(f"链路 {link} 已断开，不能补送")
                targets = [link]

            inflight = {lid: set(self._inflight_seqs(lid)) for lid in targets}
            count = 0
            for piece in self.pieces:
                if piece.end <= self.data_ack:
                    continue
                if any(piece.seq in inflight[lid] for lid in targets):
                    # Already queued during the current online period.  Old
                    # copies waiting in ``late`` never block a retransmit: they
                    # were sent before the cut and are released separately.
                    continue
                target = targets[count % len(targets)]
                piece.sends += 1
                piece.last_link = target
                self.links[target].inflight.append(
                    Attempt(
                        seq=piece.seq,
                        link=target,
                        number=piece.sends,
                        epoch=self.links[target].epoch,
                    )
                )
                inflight[target].add(piece.seq)
                count += 1
            if count == 0:
                raise DrillError(
                    "没有需要补送的片段（均已在途或已被数据级确认）"
                )
            self._log(
                "retransmit",
                f"补送：{'/'.join(targets)} 排入 {count} 个未获数据级确认的片段",
                None,
                level="good",
            )
            return self.snapshot()

    # ----------------------------------------------------------- receiver ops
    def arrive(
        self,
        link: str,
        seq: Optional[int] = None,
        allow_down: bool = False,
        log: bool = True,
    ) -> dict:
        """Deliver one in-flight fragment from a link to the receiver.

        Ordinary delivery (``allow_down=False``) only consumes copies queued
        during the current online period.  ``allow_down=True`` is the late
        path: it takes a copy from the back-log of the *earliest* preceding
        cut, preserving that batch's original send order.
        """
        with self._lock:
            st = self._check_link(link)
            if not st.up and not allow_down:
                raise DrillError(
                    f"链路 {link} 已断开；如需放行断链前的在途片段，请使用“迟到放行”"
                )
            want: Optional[int] = None
            if seq is not None:
                try:
                    want = int(seq)
                except (TypeError, ValueError):
                    raise DrillError("片号必须是整数", 400) from None

            late = bool(allow_down)
            if late:
                if not st.late:
                    if seq is None:
                        raise DrillError(f"链路 {link} 没有待放行的旧副本")
                    raise DrillError(f"片段 #{seq} 不在链路 {link} 的待放行队列中")
                if want is None:
                    attempt = self._late_pop(link)
                else:
                    # Same semantics as the live queue: take the first old copy
                    # with this seq; an older batch of the same piece may exist.
                    match = None
                    for i, old in enumerate(st.late):
                        if old.seq == want:
                            match = i
                            break
                    if match is None:
                        raise DrillError(
                            f"片段 #{seq} 不在链路 {link} 的待放行队列中"
                        )
                    if match == 0:
                        attempt = self._late_pop(link)
                    else:
                        attempt = st.late[match]
                        del st.late[match]
                        left = st.late_counts.get(attempt.seq, 0) - 1
                        if left > 0:
                            st.late_counts[attempt.seq] = left
                        else:
                            st.late_counts.pop(attempt.seq, None)
            else:
                idx = None
                for i, live in enumerate(st.inflight):
                    if want is None or live.seq == want:
                        idx = i
                        break
                if idx is None:
                    if seq is None:
                        raise DrillError(f"链路 {link} 没有在途片段")
                    raise DrillError(f"片段 #{seq} 不在链路 {link} 的在途队列中")
                attempt = st.inflight[idx]
                del st.inflight[idx]

            piece = self.pieces[attempt.seq]

            self.arrivals += 1
            st.delivered += 1
            st.bytes_delivered += len(piece.data)
            if st.highest_seq is None or piece.seq > st.highest_seq:
                st.highest_seq = piece.seq
            piece.subflow_acks += 1
            piece.ack_links[link] += 1
            piece.last_link = link
            if late:
                piece.late_copies += 1

            outcome = self._receive(piece)
            if outcome == "duplicate":
                st.duplicate_arrivals += 1
                self.duplicates_ignored += 1
            if log:
                prefix = "迟到到达" if late else "到达"
                detail = {
                    "contiguous": f"数据级确认推进到 {self.data_ack} 字节",
                    "cached": f"乱序缓存 {len(self.cache)}/{self.cache_cap}",
                    "duplicate": "数据已存在，丢弃迟到副本（子流确认仍记账）",
                    "cache_full": "乱序缓存已满且非缺口片段，拒绝数据级交付，待补送",
                }[outcome]
                level = "warn" if outcome == "cache_full" else (
                    "good" if outcome == "contiguous" else "info"
                )
                self._log(
                    "arrive",
                    f"{prefix}：片段 #{piece.seq} ← 链路 {link}；{detail}",
                    link,
                    piece.seq,
                    level=level,
                )
            return self.snapshot()

    def _receive(self, piece: Piece) -> str:
        if piece.seq < self.rcv_next or piece.seq in self.cache:
            return "duplicate"
        if piece.seq == self.rcv_next:
            self._accept_contiguous(piece)
            return "contiguous"
        if len(self.cache) < self.cache_cap:
            self.cache[piece.seq] = piece.data
            return "cached"
        # A fragment that exactly fills the current gap is never refused.
        # Here seq > rcv_next, so it cannot fill the gap.  Refuse it.
        self.cache_rejected += 1
        return "cache_full"

    def _accept_contiguous(self, piece: Piece) -> None:
        self.chunks.append(piece.data)
        self.rcv_next += 1
        self.data_ack = piece.end
        while self.rcv_next in self.cache:
            buffered = self.cache.pop(self.rcv_next)
            self.chunks.append(buffered)
            self.data_ack = self.pieces[self.rcv_next].end
            self.rcv_next += 1
        if self.rcv_next == self.piece_count and not self.completed_at:
            self.completed_at = _utc_now()
            self._log(
                "complete",
                f"接收端已按序拼出完整文件（{self.file_size} 字节），可下载",
                level="good",
            )

    def release_inflight(self, link: str) -> dict:
        """Release the oldest pending batch of old copies on a cut link.

        A link may be cut and restored repeatedly; each cut snapshots its
        in-flight queue as one ordered batch into ``late``.  The release drains
        the earliest batch in its original send order, regardless of whether
        the link is currently up, and never touches copies queued after the
        latest restore.  Every release consumes at most one batch, so copies
        from different cuts stay independently observable.
        """
        with self._lock:
            st = self._check_link(link)
            if not st.late:
                raise DrillError(f"链路 {link} 没有待放行的旧副本")
            # Find the end of the oldest batch.  Batches are contiguous in the
            # deque; a batch boundary is where the attempt's epoch differs
            # from the one we started with.
            first_epoch = st.late[0].epoch
            count = 0
            for old in st.late:
                if old.epoch != first_epoch:
                    break
                count += 1
            self._log(
                "release",
                f"放行链路 {link} 的旧副本 {count} 片（按原投递顺序迟到到达；"
                f"其余待放行 {len(st.late) - count} 片保留）",
                link,
                level="warn",
            )
            for _ in range(count):
                self.arrive(link, allow_down=True, log=True)
            return self.snapshot()

    def arrive_all(self, link: str, allow_down: bool = False) -> dict:
        with self._lock:
            st = self._check_link(link)
            if allow_down:
                count = len(st.late)
            else:
                count = len(st.inflight)
            if count == 0:
                raise DrillError(
                    f"链路 {link} 没有{'待放行旧副本' if allow_down else '在途片段'}"
                )
            if not st.up and not allow_down:
                raise DrillError(f"链路 {link} 已断开，请使用“迟到放行”")
            for _ in range(count):
                self.arrive(link, allow_down=allow_down, log=True)
            return self.snapshot()

    def download_bytes(self) -> bytes:
        with self._lock:
            if not self.complete:
                raise DrillError("文件尚未完整拼出，不能下载", 409)
            result = b"".join(self.chunks)
            if len(result) != self.file_size or hashlib.sha256(result).digest() != bytes.fromhex(self.sha256):
                raise DrillError("接收端数据一致性校验失败", 500)
            return result

    # ---------------------------------------------------------------- reports
    @property
    def complete(self) -> bool:
        return self.rcv_next == self.piece_count

    def _piece_state(self, piece: Piece) -> str:
        if piece.end <= self.data_ack:
            return "acked"
        if piece.seq in self.cache:
            return "cached"
        if any(a.seq == piece.seq for a in self.links["A"].inflight) or any(
            a.seq == piece.seq for a in self.links["B"].inflight
        ):
            return "inflight"
        if any(self._late_has(lid, piece.seq) for lid in LINK_IDS):
            return "late"
        if piece.sends == 0:
            return "unsent"
        if piece.subflow_acks > 0:
            return "rejected"
        return "sent"

    def snapshot(self) -> dict:
        with self._lock:
            retained = [p for p in self.pieces if p.sends > 0 and p.end > self.data_ack]
            subflow_acked_retained = [p for p in retained if p.subflow_acks > 0]
            unsent = [p for p in self.pieces if p.sends == 0]
            inflight_total = sum(len(st.inflight) for st in self.links.values())
            # O(number of link states), not O(size of the late backlog).
            late_total = sum(len(st.late) for st in self.links.values())
            pieces = []
            for p in self.pieces:
                pieces.append(
                    {
                        "seq": p.seq,
                        "start": p.start,
                        "end": p.end,
                        "size": len(p.data),
                        "sends": p.sends,
                        "subflow_acks": p.subflow_acks,
                        "ack_links": dict(p.ack_links),
                        "last_link": p.last_link,
                        "late_copies": p.late_copies,
                        "state": self._piece_state(p),
                    }
                )
            link_reports = {}
            for lid, st in self.links.items():
                link_reports[lid] = {
                    "up": st.up,
                    "epoch": st.epoch,
                    "inflight_seqs": [a.seq for a in st.inflight],
                    "inflight_count": len(st.inflight),
                    "late_count": len(st.late),
                    "delivered": st.delivered,
                    "bytes_delivered": st.bytes_delivered,
                    "highest_seq": st.highest_seq,
                    "duplicate_arrivals": st.duplicate_arrivals,
                }
            return {
                "session": {
                    "id": self.id,
                    "file_name": self.file_name,
                    "file_size": self.file_size,
                    "sha256": self.sha256,
                    "piece_size": self.piece_size,
                    "piece_count": self.piece_count,
                    "cache_cap": self.cache_cap,
                    "created_at": self.created_at,
                    "completed_at": self.completed_at,
                    "complete": self.complete,
                },
                "ack": {
                    "data_ack_bytes": self.data_ack,
                    "data_ack_pieces": self.rcv_next,
                    "data_ack_percent": round(100.0 * self.data_ack / self.file_size, 1),
                    "links": link_reports,
                },
                "receiver": {
                    "rcv_next": self.rcv_next,
                    "cache_count": len(self.cache),
                    "cache_cap": self.cache_cap,
                    "cache_seqs": list(self.cache.keys()),
                    "cache_rejected": self.cache_rejected,
                    "duplicates_ignored": self.duplicates_ignored,
                    "arrivals": self.arrivals,
                },
                "sender": {
                    "retained_count": len(retained),
                    "retained_seqs": [p.seq for p in retained],
                    "retained_subflow_acked_count": len(subflow_acked_retained),
                    "retained_subflow_acked_seqs": [
                        p.seq for p in subflow_acked_retained
                    ],
                    "released_count": sum(
                        1 for p in self.pieces if p.end <= self.data_ack
                    ),
                    "unsent_count": len(unsent),
                    "unsent_seqs": [p.seq for p in unsent],
                    "inflight_total": inflight_total,
                    "late_total": late_total,
                },
                "pieces": pieces,
                "events": list(self.events)[:120],
            }


class DrillStore:
    """Holds the single in-memory drill session used by the web UI."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._session: Optional[DrillSession] = None

    def create(self, file_name: str, data: bytes, cache_cap: int = 8,
               piece_size: int = DEFAULT_PIECE_SIZE) -> DrillSession:
        session = DrillSession(file_name, data, cache_cap, piece_size)
        with self._lock:
            self._session = session
        return session

    def get(self) -> Optional[DrillSession]:
        with self._lock:
            return self._session

    def require(self) -> DrillSession:
        session = self.get()
        if session is None:
            raise DrillError("尚未创建演练，请先上传文件", 404)
        return session
