# DNSE MQTT — VN30 realtime (Python template)

Kịch bản (script) độc lập, gọn nhẹ để lấy dữ liệu **VN30** (và các chỉ số công khai khác) theo thời gian thực từ DNSE qua **MQTT bằng WebSocket**.

- Không có chức năng đặt lệnh
- Không lưu cứng (hard-code) tài khoản/mật khẩu trong code
- Không phụ thuộc vào bất kỳ dự án giao dịch nào khác

## Yêu cầu

- Python 3.10+
- Một tài khoản DNSE / Entrade có thể lấy mã JWT dữ liệu thị trường

```bash
python -m venv .venv

# Trên Windows
.\.venv\Scripts\pip install -r requirements.txt

# Trên macOS / Linux
.venv/bin/pip install -r requirements.txt
```

## Cấu hình (Mới cập nhật)

Bây giờ bạn có thể sử dụng file `.env` để lưu thông tin đăng nhập tự động. Tạo một file tên là `.env` trong thư mục gốc với nội dung:

```env
DNSE_USERNAME=email_hoac_sdt_hoac_id
DNSE_PASSWORD=mat_khau_cua_ban
```

Hoặc thiết lập biến môi trường trực tiếp từ dòng lệnh:

```bash
# Windows PowerShell
$env:DNSE_USERNAME = "email_hoac_sdt_hoac_id"
$env:DNSE_PASSWORD = "mat_khau_cua_ban"

# macOS / Linux
export DNSE_USERNAME="email_hoac_sdt_hoac_id"
export DNSE_PASSWORD="mat_khau_cua_ban"
```

## Cách chạy

```bash
# Windows
.\.venv\Scripts\python vn30_mqtt_realtime.py

# Kèm dữ liệu nến 1 phút (OHLC) + tự động dừng sau 5 phút (300 giây)
.\.venv\Scripts\python vn30_mqtt_realtime.py --ohlc --duration 300

# Chạy cho một chỉ số khác
.\.venv\Scripts\python vn30_mqtt_realtime.py --index VNINDEX
```

Dữ liệu trả về được in ra theo định dạng **một đối tượng JSON mỗi dòng** trên màn hình (stdout), rất dễ dàng để chuyển hướng lưu vào file. Log thông báo sẽ được xuất qua stderr.

Ví dụ 1 dòng dữ liệu:

```json
{"ts_utc":"2026-08-12T04:30:00+00:00","topic":"plaintext/quotes/index/MI/VN30","payload":{...}}
```

## Cách hoạt động

```
đăng nhập (/api/auth) → lấy JWT Token
       ↓
lấy profile (/api/me) → lấy investorId
       ↓
Kết nối MQTT qua WebSocket (username=investorId, password=JWT)
       ↓
Đăng ký nhận (subscribe) các kênh dữ liệu công khai cho VN30
```

Các đường dẫn (endpoint) mặc định từ tài liệu hướng dẫn của DNSE:

| Bước | Giá trị |
| --- | --- |
| Auth (Đăng nhập) | `POST https://services.entrade.com.vn/dnse-user-service/api/auth` |
| Profile (Hồ sơ) | `GET https://services.entrade.com.vn/dnse-user-service/api/me` |
| MQTT host | `datafeed-lts.dnse.com.vn:443` đường dẫn `/wss` |
| Chỉ số (Index) | `plaintext/quotes/index/MI/VN30` |
| Nến 1 phút (OHLC)| `plaintext/quotes/index/OHLC/1/VN30` |

Nếu tài khoản của bạn nằm ở một luồng dữ liệu khác (ví dụ: môi trường KRX), bạn có thể ghi đè host/path:

```bash
python vn30_mqtt_realtime.py --host datafeed-lts.dnse.com.vn --path /wss
```

## Mở rộng (Dành cho Developer)

Bạn có thể viết thêm code xử lý riêng mà không cần sửa file gốc:

```python
import os
from vn30_mqtt_realtime import (
    Credentials,
    SubscriptionPlan,
    Vn30MqttStream,
    open_session,
)

def handle(topic, parsed, raw):
    if isinstance(parsed, dict):
        print(topic, parsed.get("value") or parsed.get("close") or parsed)

session = open_session(Credentials(os.environ["DNSE_USERNAME"], os.environ["DNSE_PASSWORD"]))
stream = Vn30MqttStream(
    session,
    SubscriptionPlan(index_symbol="VN30", include_ohlc_1m=True),
    on_message=handle,
)
stream.run_until(duration_sec=60)
```

## An toàn & Bảo mật

- Token (JWT) được coi là một quyền truy cập dạng **đọc** (read) để lấy dữ liệu - nhưng bạn vẫn phải giữ bí mật.
- Không commit file `.env` hoặc mật khẩu thật lên Git.
- Tôn trọng Điều khoản Dịch vụ (ToS) và giới hạn truy cập (rate limit) của DNSE.
- Kịch bản này **không** hỗ trợ chức năng lấy token giao dịch (trading) hay dùng API đặt lệnh.

## Xử lý sự cố (Troubleshooting)

| Dấu hiệu | Cách kiểm tra |
| --- | --- |
| Auth HTTP 401 | Kiểm tra lại Username/Password; tài khoản có bị khóa không |
| Connect refused | Kiểm tra Host/Path TLS; hoặc do mạng công ty chặn |
| Không có tin nhắn| Ngoài giờ giao dịch; Sai tên topic; JWT hết hạn (khoảng 8 tiếng) |
| Lỗi import `paho` | Chạy lệnh `pip install -r requirements.txt` để cài thư viện |

Nếu DNSE đổi tên topic hoặc đổi máy chủ (host), hãy cập nhật lại `--host` / `--path` hoặc các chuỗi topic trong `SubscriptionPlan.topics()` - giữ nguyên các phần còn lại.

## Cấu trúc File

```
vn30_mqtt_realtime.py   File mã nguồn chính
requirements.txt        Danh sách các thư viện phụ thuộc
.env                    File cấu hình tài khoản cá nhân (tự tạo)
README.md               File hướng dẫn này
```
