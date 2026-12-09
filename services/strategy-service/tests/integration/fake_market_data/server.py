"""Recorded quote SSE stand-in for market-data-service-integration.

The first stream waits until POST /control/play, sends the live quote, and
closes. The next stream resends that quote (same provider_timestamp), sends
one newer quote, and stays open.
"""

import json
import logging
import os
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

RECORDING_PATH = Path(__file__).with_name("recording.json")


def _stamp(base: datetime, offset_seconds: int) -> str:
    moment = base + timedelta(seconds=offset_seconds)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _quote(recording: dict, point: dict, base: datetime) -> dict:
    stamp = _stamp(base, point["offset_seconds"])
    return {
        "provider": recording["provider"],
        "asset_class": recording["asset_class"],
        "symbol": recording["symbol"],
        "bid": None,
        "ask": None,
        "last": point["last"],
        "currency": recording["currency"],
        "provider_timestamp": stamp,
        "received_at": stamp,
        "raw_payload": {"recording": True},
    }


def _frame(quote: dict) -> bytes:
    payload = json.dumps(quote, separators=(",", ":"))
    return f"event: quote\ndata: {payload}\n\n".encode()


def load_tape(base: datetime) -> dict:
    """Resolve the recording against one base time. The test and the server share this."""
    recording = json.loads(RECORDING_PATH.read_text())
    live = _quote(recording, recording["live"], base)
    continuation = _quote(recording, recording["continuation"], base)
    return {
        "history": [_quote(recording, point, base) for point in recording["history"]],
        "live": live,
        "continuation": continuation,
        "live_frame": _frame(live),
        "continuation_frame": _frame(continuation),
    }


class Tape:
    """One play, then one reconnect. Later connections only stay open."""

    def __init__(self, live_frame: bytes, continuation_frame: bytes) -> None:
        self.live_frame = live_frame
        self.continuation_frame = continuation_frame
        self._lock = threading.Lock()
        self._played = False
        self._waiters: list[threading.Event] = []
        self._live_claimed = False
        self._live_done = False
        self._reconnect_done = False

    def attach(self) -> tuple[str, threading.Event | None]:
        with self._lock:
            if not self._played:
                event = threading.Event()
                self._waiters.append(event)
                return "wait", event
            return self._claim_locked(), None

    def play(self) -> str:
        with self._lock:
            if self._played:
                return "already"
            if not self._waiters:
                return "nobody"
            self._played = True
            current = self._waiters[-1]
            self._waiters.clear()
        current.set()
        return "ok"

    def claim_after_wait(self) -> str:
        with self._lock:
            return self._claim_locked()

    def live_failed(self) -> None:
        with self._lock:
            self._live_claimed = False

    def mark_live_done(self) -> None:
        with self._lock:
            self._live_done = True

    def _claim_locked(self) -> str:
        if not self._live_done:
            if self._live_claimed:
                return "hold"
            self._live_claimed = True
            return "live"
        if not self._reconnect_done:
            self._reconnect_done = True
            return "reconnect"
        return "hold"


class Handler(BaseHTTPRequestHandler):
    # Chunked HTTP/1.1 so a held stream delivers frames before the socket closes.
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:
        logging.info("%s - %s", self.address_string(), fmt % args)

    def do_GET(self) -> None:
        if urlparse(self.path).path != "/market-data/stream":
            self.send_error(404)
            return
        self._stream()

    def do_POST(self) -> None:
        if urlparse(self.path).path != "/control/play":
            self.send_error(404)
            return
        reason = self.server.tape.play()
        if reason != "ok":
            body = json.dumps({"reason": reason}).encode()
            self.send_response(409)
        else:
            body = json.dumps({"status": "playing"}).encode()
            self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _stream(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        self._write_chunk(b": connected\n\n")
        tape: Tape = self.server.tape
        role, event = tape.attach()
        logging.info("Stream connection role=%s", role)
        if role == "wait":
            assert event is not None
            while not event.wait(1):
                if self.server.hold.is_set():
                    self._end_chunked()
                    return
            role = tape.claim_after_wait()
            logging.info("Released waiting stream as role=%s", role)
        sent_live = False
        try:
            if role == "live":
                self._write_chunk(tape.live_frame)
                sent_live = True
                tape.mark_live_done()
                self._end_chunked()
                self.close_connection = True
                return
            if role == "reconnect":
                self._write_chunk(tape.live_frame)
                self._write_chunk(tape.continuation_frame)
                self._hold()
                return
            self._hold()
        except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
            if role == "live" and not sent_live:
                tape.live_failed()
            logging.info("Stream closed role=%s", role)

    def _write_chunk(self, payload: bytes) -> None:
        self.wfile.write(f"{len(payload):X}\r\n".encode())
        self.wfile.write(payload)
        self.wfile.write(b"\r\n")
        self.wfile.flush()

    def _end_chunked(self) -> None:
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    def _hold(self) -> None:
        while not self.server.hold.wait(5):
            self._write_chunk(b": ping\n\n")


class QuoteServer(ThreadingHTTPServer):
    def __init__(self, address: tuple[str, int], tape: Tape) -> None:
        super().__init__(address, Handler)
        self.tape = tape
        self.hold = threading.Event()
        self.daemon_threads = True


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    raw_base = os.environ.get("QUOTE_BASE_TIMESTAMP", "").strip()
    if not raw_base:
        raise RuntimeError("QUOTE_BASE_TIMESTAMP is required")
    base = datetime.fromisoformat(raw_base.replace("Z", "+00:00"))
    tape = load_tape(base)
    port = int(os.environ.get("PORT", "8005"))
    server = QuoteServer(
        ("0.0.0.0", port),
        Tape(tape["live_frame"], tape["continuation_frame"]),
    )
    logging.info("Recorded quote stream listening on %s", port)
    try:
        server.serve_forever()
    finally:
        server.hold.set()
        server.server_close()


if __name__ == "__main__":
    main()
