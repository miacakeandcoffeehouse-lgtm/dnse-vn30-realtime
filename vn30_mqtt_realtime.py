#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
DNSE MQTT — VN30 realtime template
==================================

Kịch bản (script) độc lập, gọn nhẹ để lấy dữ liệu **VN30** theo thời gian thực từ DNSE qua
MQTT-over-WebSocket (các kênh dữ liệu thị trường công khai).

Chức năng chính
------------
1. Đăng nhập vào dịch vụ người dùng Entrade / DNSE → lấy mã JWT
2. Tra cứu mã investorId từ API /api/me
3. Kết nối MQTT (WSS) bằng danh tính vừa lấy
4. Đăng ký nhận (Subscribe) giá chỉ số VN30 + tùy chọn nến 1 phút (OHLC)
5. In từng tin nhắn ra theo định dạng JSON có cấu trúc (trên stdout)

Những gì script này KHÔNG làm
-------------------
- Không đặt / sửa / hủy lệnh giao dịch
- Không lưu trữ cố định mật khẩu/token
- Không phụ thuộc vào bất kỳ dự án nào khác

Thông tin đăng nhập
-----------
Ưu tiên sử dụng biến môi trường (không bao giờ viết cứng mật khẩu vào code):

    DNSE_USERNAME   email | số điện thoại | mã lưu ký
    DNSE_PASSWORD   mật khẩu tài khoản

Hoặc truyền qua tham số --username / --password (cách này có rủi ro lưu trong lịch sử lệnh — dùng env an toàn hơn).

Yêu cầu thư viện
------------
    pip install -r requirements.txt

Tài liệu (công khai)
-------------
- Auth / me / MQTT env: Tài liệu hướng dẫn dữ liệu thị trường DNSE LightSpeed / Entrade X
- Kênh dữ liệu (topic) (ví dụ được dùng ở đây):
    plaintext/quotes/index/MI/VN30
    plaintext/quotes/index/OHLC/1/VN30

Cách chạy
---
    python vn30_mqtt_realtime.py
    python vn30_mqtt_realtime.py --ohlc --duration 300
    python vn30_mqtt_realtime.py --host datafeed-lts.dnse.com.vn --path /wss

Giấy phép: Tự do sử dụng; bạn tự chịu trách nhiệm tuân thủ Điều khoản dịch vụ (ToS) của DNSE.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import signal
import ssl
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterable

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

try:
    import requests
except ImportError as exc:  # pragma: no cover
    raise SystemExit(
        "Missing dependency: requests\n  pip install -r requirements.txt"
    ) from exc

try:
    import paho.mqtt.client as mqtt
except ImportError as exc:  # pragma: no cover
    raise SystemExit(
        "Missing dependency: paho-mqtt\n  pip install -r requirements.txt"
    ) from exc


# ---------------------------------------------------------------------------
# Cấu hình mặc định (có thể ghi đè qua CLI / biến môi trường — không gắn cứng với dự án)
# ---------------------------------------------------------------------------

DEFAULT_AUTH_URL = "https://services.entrade.com.vn/dnse-user-service/api/auth"
DEFAULT_ME_URL = "https://services.entrade.com.vn/dnse-user-service/api/me"
DEFAULT_MQTT_HOST = "datafeed-lts.dnse.com.vn"
DEFAULT_MQTT_PORT = 443
DEFAULT_MQTT_PATH = "/wss"
DEFAULT_INDEX = "VN30"
CLIENT_ID_PREFIX = "dnse-price-json-mqtt-ws-sub"

LOG = logging.getLogger("vn30_mqtt")


# ---------------------------------------------------------------------------
# Các cấu trúc dữ liệu (Models)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Credentials:
    username: str
    password: str


@dataclass(frozen=True)
class Session:
    """Phiên làm việc đã xác thực (gồm JWT + mã nhà đầu tư investor_id)."""

    token: str
    investor_id: str
    raw_profile: dict[str, Any] = field(default_factory=dict, repr=False)


@dataclass(frozen=True)
class MqttSettings:
    host: str = DEFAULT_MQTT_HOST
    port: int = DEFAULT_MQTT_PORT
    path: str = DEFAULT_MQTT_PATH
    keepalive: int = 60


@dataclass(frozen=True)
class SubscriptionPlan:
    """Các kênh (topic) cần đăng ký nhận dữ liệu sau khi kết nối thành công (CONNACK)."""

    index_symbol: str = DEFAULT_INDEX
    include_ohlc_1m: bool = False

    def topics(self) -> list[tuple[str, int]]:
        # QoS 0 là mức tiêu chuẩn cho các báo giá công khai tần suất cao.
        symbol = self.index_symbol.upper()
        items: list[tuple[str, int]] = [
            (f"plaintext/quotes/index/MI/{symbol}", 0),
        ]
        if self.include_ohlc_1m:
            items.append((f"plaintext/quotes/index/OHLC/1/{symbol}", 0))
        return items


# ---------------------------------------------------------------------------
# Xác thực (Auth)
# ---------------------------------------------------------------------------

class DnseAuthError(RuntimeError):
    """Lỗi khi đăng nhập hoặc lấy thông tin hồ sơ (profile)."""


def login(credentials: Credentials, auth_url: str = DEFAULT_AUTH_URL) -> str:
    """Gửi yêu cầu POST tới /api/auth → Nhận chuỗi JWT (thường có hiệu lực ~8 tiếng)."""
    response = requests.post(
        auth_url,
        json={"username": credentials.username, "password": credentials.password},
        timeout=30,
        headers={"Accept": "application/json", "Content-Type": "application/json"},
    )
    if response.status_code >= 400:
        raise DnseAuthError(
            f"Auth failed HTTP {response.status_code}: {response.text[:300]}"
        )
    payload = response.json()
    token = payload.get("token")
    if not token:
        raise DnseAuthError(f"Auth response missing 'token': keys={list(payload)}")
    return str(token)


def fetch_profile(token: str, me_url: str = DEFAULT_ME_URL) -> dict[str, Any]:
    """Gửi yêu cầu GET tới /api/me kèm Bearer token → Nhận dictionary chứa hồ sơ (cần lấy investorId từ đây)."""
    response = requests.get(
        me_url,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        },
        timeout=30,
    )
    if response.status_code >= 400:
        raise DnseAuthError(
            f"/api/me failed HTTP {response.status_code}: {response.text[:300]}"
        )
    return response.json()


def open_session(
    credentials: Credentials,
    *,
    auth_url: str = DEFAULT_AUTH_URL,
    me_url: str = DEFAULT_ME_URL,
) -> Session:
    token = login(credentials, auth_url=auth_url)
    profile = fetch_profile(token, me_url=me_url)
    investor_id = profile.get("investorId")
    if not investor_id:
        raise DnseAuthError(
            f"Profile missing investorId; keys={list(profile.keys())}"
        )
    return Session(token=token, investor_id=str(investor_id), raw_profile=profile)


# ---------------------------------------------------------------------------
# MQTT client (Máy khách MQTT)
# ---------------------------------------------------------------------------

MessageHandler = Callable[[str, dict[str, Any] | str | None, bytes], None]


def _make_client_id(investor_id: str) -> str:
    # Định dạng theo tài liệu DNSE: prefix-username-random
    suffix = uuid.uuid4().hex[:12]
    return f"{CLIENT_ID_PREFIX}-{investor_id}-{suffix}"


def _default_on_message(topic: str, parsed: dict[str, Any] | str | None, raw: bytes) -> None:
    now_str = datetime.now(timezone.utc).isoformat()
    record = {
        "ts_utc": now_str,
        "topic": topic,
        "payload": parsed if parsed is not None else raw.decode("utf-8", errors="replace"),
    }
    # Vẫn in ra màn hình để theo dõi
    print(json.dumps(record, ensure_ascii=False), flush=True)

    # 1. Ghi nối tiếp vào file JSONL (Mỗi dòng là một object JSON)
    with open("vn30_data.jsonl", "a", encoding="utf-8") as f_json:
        f_json.write(json.dumps(record, ensure_ascii=False) + "\n")

    # 2. Ghi nối tiếp vào file CSV
    csv_file = "vn30_data.csv"
    file_exists = os.path.isfile(csv_file)
    with open(csv_file, "a", encoding="utf-8", newline="") as f_csv:
        if isinstance(parsed, dict):
            # Nếu payload là JSON dictionary, dẹt hóa nó để làm các cột CSV
            row = {"ts_utc": now_str, "topic": topic}
            row.update(parsed)
            writer = csv.DictWriter(f_csv, fieldnames=list(row.keys()))
            if not file_exists:
                writer.writeheader() # Ghi dòng tiêu đề nếu file mới tạo
            writer.writerow(row)
        else:
            # Nếu payload không phải JSON, lưu dạng thô vào 1 cột
            writer = csv.writer(f_csv)
            if not file_exists:
                writer.writerow(["ts_utc", "topic", "payload"])
            writer.writerow([now_str, topic, record["payload"]])


class Vn30MqttStream:
    """Lớp bao bọc (wrapper) mỏng quanh paho-mqtt để lấy dữ liệu thị trường qua WSS của DNSE."""

    def __init__(
        self,
        session: Session,
        plan: SubscriptionPlan,
        settings: MqttSettings | None = None,
        on_message: MessageHandler | None = None,
    ) -> None:
        self.session = session
        self.plan = plan
        self.settings = settings or MqttSettings()
        self.on_message = on_message or _default_on_message
        self._client: mqtt.Client | None = None
        self._connected = False
        self._stop = False

    def _build_client(self) -> mqtt.Client:
        client_id = _make_client_id(self.session.investor_id)

        # paho-mqtt v2 dùng CallbackAPIVersion; giữ nguyên hàm tạo tương thích v1 khi có thể.
        try:
            client = mqtt.Client(
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                client_id=client_id,
                transport="websockets",
                protocol=mqtt.MQTTv311,
                clean_session=True,
            )
        except (AttributeError, TypeError):
            client = mqtt.Client(
                client_id=client_id,
                transport="websockets",
                protocol=mqtt.MQTTv311,
                clean_session=True,
            )

        client.username_pw_set(self.session.investor_id, self.session.token)
        client.tls_set(cert_reqs=ssl.CERT_REQUIRED)
        client.ws_set_options(path=self.settings.path)

        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.on_subscribe = self._on_subscribe
        return client

    # ---- các hàm callback (hỗ trợ cả chữ ký hàm của paho v1 và v2) ----

    def _on_connect(self, client: mqtt.Client, userdata: Any, *args: Any) -> None:
        # v2: (client, userdata, flags, reason_code, properties)
        # v1: (client, userdata, flags, rc)
        rc = args[1] if len(args) >= 2 else args[0]
        code = int(getattr(rc, "value", rc))
        if code != 0:
            LOG.error("MQTT connect refused rc=%s", rc)
            self._connected = False
            return
        self._connected = True
        LOG.info("MQTT connected → subscribing %s", self.plan.topics())
        for topic, qos in self.plan.topics():
            client.subscribe(topic, qos=qos)

    def _on_disconnect(self, client: mqtt.Client, userdata: Any, *args: Any) -> None:
        self._connected = False
        LOG.warning("MQTT disconnected args=%s", args)

    def _on_subscribe(self, client: mqtt.Client, userdata: Any, *args: Any) -> None:
        LOG.info("MQTT subscribe ack args=%s", args)

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        raw = bytes(msg.payload or b"")
        parsed: dict[str, Any] | str | None
        try:
            text = raw.decode("utf-8")
            parsed = json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError):
            parsed = None
        try:
            self.on_message(msg.topic, parsed, raw)
        except Exception:  # noqa: BLE001 — user handler must not kill the loop
            LOG.exception("on_message handler failed topic=%s", msg.topic)

    # ---- vòng đời (lifecycle) ----

    def start(self) -> None:
        if self._client is not None:
            raise RuntimeError("Stream already started")
        self._client = self._build_client()
        LOG.info(
            "Connecting wss://%s:%s%s as investorId=%s",
            self.settings.host,
            self.settings.port,
            self.settings.path,
            self.session.investor_id,
        )
        self._client.connect(
            self.settings.host,
            self.settings.port,
            keepalive=self.settings.keepalive,
        )
        self._client.loop_start()

    def stop(self) -> None:
        self._stop = True
        client = self._client
        if client is None:
            return
        try:
            client.loop_stop()
        finally:
            try:
                client.disconnect()
            except Exception:  # noqa: BLE001
                pass
            self._client = None
            self._connected = False
        LOG.info("Stream stopped")

    def run_until(self, duration_sec: float | None = None) -> None:
        """Chặn (block) cho đến khi bấm Ctrl+C, dừng từ bên ngoài hoặc hết thời gian duration."""
        self.start()
        deadline = None if duration_sec is None else (time.monotonic() + duration_sec)
        try:
            while not self._stop:
                if deadline is not None and time.monotonic() >= deadline:
                    LOG.info("Duration reached (%.0fs)", duration_sec)
                    break
                time.sleep(0.2)
        finally:
            self.stop()


# ---------------------------------------------------------------------------
# CLI (Giao diện dòng lệnh)
# ---------------------------------------------------------------------------

def _env_or_none(*names: str) -> str | None:
    for name in names:
        value = os.environ.get(name)
        if value:
            return value
    return None


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="DNSE MQTT template: Đọc luồng dữ liệu VN30 (hoặc chỉ số khác) theo thời gian thực.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--username",
        default=_env_or_none("DNSE_USERNAME", "ENTRADE_USERNAME"),
        help="Tài khoản đăng nhập DNSE (hoặc dùng biến môi trường DNSE_USERNAME)",
    )
    parser.add_argument(
        "--password",
        default=_env_or_none("DNSE_PASSWORD", "ENTRADE_PASSWORD"),
        help="Mật khẩu DNSE (hoặc dùng biến môi trường DNSE_PASSWORD)",
    )
    parser.add_argument("--index", default=DEFAULT_INDEX, help="Mã chỉ số (Index symbol)")
    parser.add_argument(
        "--ohlc",
        action="store_true",
        help="Đăng ký nhận thêm dữ liệu nến 1 phút (OHLC) cho chỉ số này",
    )
    parser.add_argument("--host", default=DEFAULT_MQTT_HOST, help="Máy chủ MQTT WSS")
    parser.add_argument("--port", type=int, default=DEFAULT_MQTT_PORT, help="Cổng MQTT WSS")
    parser.add_argument("--path", default=DEFAULT_MQTT_PATH, help="Đường dẫn WebSocket")
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Số giây chạy trước khi tự thoát (mặc định: chạy mãi đến khi bấm Ctrl+C)",
    )
    parser.add_argument(
        "--auth-url",
        default=DEFAULT_AUTH_URL,
        help="Đường dẫn API đăng nhập",
    )
    parser.add_argument(
        "--me-url",
        default=DEFAULT_ME_URL,
        help="Đường dẫn API lấy thông tin profile",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Bật log chi tiết (DEBUG)",
    )
    return parser.parse_args(list(argv) if argv is not None else None)


def configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
        stream=sys.stderr,
    )


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    configure_logging(args.verbose)

    if not args.username or not args.password:
        LOG.error(
            "Thiếu thông tin đăng nhập. Hãy thiết lập biến DNSE_USERNAME / DNSE_PASSWORD "
            "hoặc truyền tham số --username / --password."
        )
        return 2

    credentials = Credentials(username=args.username, password=args.password)
    try:
        session = open_session(
            credentials,
            auth_url=args.auth_url,
            me_url=args.me_url,
        )
    except DnseAuthError as exc:
        LOG.error("%s", exc)
        return 1

    LOG.info("Authenticated investorId=%s", session.investor_id)

    plan = SubscriptionPlan(
        index_symbol=args.index,
        include_ohlc_1m=bool(args.ohlc),
    )
    settings = MqttSettings(host=args.host, port=args.port, path=args.path)
    stream = Vn30MqttStream(session=session, plan=plan, settings=settings)

    def _handle_signal(signum: int, frame: Any) -> None:  # noqa: ARG001
        LOG.info("Signal %s — shutting down", signum)
        stream.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    stream.run_until(duration_sec=args.duration)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
