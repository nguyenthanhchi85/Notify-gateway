# Notify Gateway

Cổng gửi thông báo tập trung viết bằng **Rust**: nhận yêu cầu từ **Kafka**, **RabbitMQ** hoặc
**REST API**, rồi gửi ra **Telegram, Zalo (OA/ZNS), Viber, Email (SMTP), SMS**. Lưu toàn bộ lịch
sử trong **PostgreSQL**, có **web quản trị** để cấu hình tài khoản gửi, template, ứng dụng client và
theo dõi kết quả.

**Mục đích chính: kiểm soát luồng ra (egress).** Các máy chủ nội bộ không cần (và không nên)
được phép ra Internet. Chỉ gateway được ra ngoài, và mọi bản tin đều được ghi lại: ai gửi, gửi gì,
gửi cho ai, qua tài khoản nào, kết quả ra sao.

```
App nội bộ ──Kafka / RabbitMQ / REST──▶ Notify Gateway ──(firewall/proxy)──▶ Telegram, Zalo, Viber, SMTP, SMS
                                              │
                                          PostgreSQL (lịch sử, hàng đợi, cấu hình)
```

## Tài liệu

| Tài liệu | Nội dung |
|---|---|
| [docs/01-phan-tich-yeu-cau.md](docs/01-phan-tich-yeu-cau.md) | Phân tích bài toán, yêu cầu chức năng/phi chức năng, quyết định thiết kế, phạm vi |
| [docs/02-kien-truc.md](docs/02-kien-truc.md) | Kiến trúc, luồng xử lý, mô hình dữ liệu, bảo mật, mở rộng |
| [docs/03-dac-ta-api.md](docs/03-dac-ta-api.md) | Định dạng bản tin, REST API, ví dụ Kafka/RabbitMQ/curl/Java, template, cấu hình SMS HTTP |
| [docs/04-ke-hoach-trien-khai.md](docs/04-ke-hoach-trien-khai.md) | Lịch triển khai, đường găng, Gantt, RACI, tiêu chí nghiệm thu, rủi ro |
| [docs/05-giai-doan-2.md](docs/05-giai-doan-2.md) | Giai đoạn 2: đính kèm, callback, DLR, failover, giám sát, SSO/2FA, chặn, giờ yên lặng, duyệt template, partition, Excel |
| [docs/06-huong-dan-su-dung.md](docs/06-huong-dan-su-dung.md) | **Hướng dẫn sử dụng giao diện quản trị, có ảnh chụp màn hình** |

## Tính năng chính

Giai đoạn 2 (đính kèm, callback, DLR, failover, metrics/cảnh báo, SSO/2FA, danh sách chặn, giờ yên lặng, duyệt template, Excel, Telegram user): xem [docs/05-giai-doan-2.md](docs/05-giai-doan-2.md).


- **3 nguồn vào, 1 định dạng**: Kafka (commit offset sau khi lưu), RabbitMQ (ack sau khi lưu), REST + API key.
- **Kênh gửi**: Telegram Bot · Zalo OA · Zalo ZNS (tự refresh token) · Viber Bot · Email SMTP · SMS Twilio ·
  **HTTP API tuỳ biến** (SMS brandname Viettel/VNPT/FPT/eSMS/SpeedSMS... cấu hình trên web, không cần code).
- **Chính sách theo ứng dụng client**: kênh / tài khoản / template được phép, **cấm nội dung tự do** (chỉ gửi qua template
  đã duyệt), IP allowlist, giới hạn tin/phút, số người nhận tối đa.
- **Template Jinja2**: biến, if/for, `money`, `mask`, kiểm tra cú pháp, xem trước, thiếu biến = lỗi.
- **Tin cậy**: chống gửi trùng (`request_id`), hẹn giờ (`send_at`), ưu tiên, retry backoff, phân loại lỗi tạm thời/vĩnh viễn,
  chạy nhiều instance (`FOR UPDATE SKIP LOCKED`), tự phục hồi job treo, graceful shutdown.
- **Kiểm toán**: lịch sử từng bản tin + từng lần thử + phản hồi nhà cung cấp, bản tin bị từ chối, nhật ký thao tác quản trị.
- **Bảo mật**: secret mã hoá AES-256-GCM, API key lưu hash, mật khẩu Argon2id, phân quyền admin/operator/viewer.
- **Web quản trị tiếng Việt** nhúng sẵn trong binary (không cần build frontend).

## Chạy nhanh

### Docker Compose (PostgreSQL + Kafka + RabbitMQ + gateway)
```bash
cp .env.example .env
# điền MASTER_KEY, JWT_SECRET, ADMIN_PASSWORD trong .env
#   MASTER_KEY:  openssl rand -base64 32
#   JWT_SECRET:  openssl rand -hex 32
docker compose up -d --build
# mở http://localhost:8080  (đăng nhập ADMIN_USERNAME / ADMIN_PASSWORD)
```

### Chạy trực tiếp
Yêu cầu: Rust ≥ 1.85, `cmake` và trình biên dịch C (để build librdkafka), PostgreSQL ≥ 13.
```bash
cp .env.example .env       # sửa DATABASE_URL, MASTER_KEY, JWT_SECRET, ADMIN_PASSWORD
cargo run --release        # tự chạy migration, tạo admin đầu tiên
```
Build không kèm Kafka / RabbitMQ: `cargo build --release --no-default-features --features rabbitmq` (hoặc `kafka`).

Lệnh phụ: `notify-gateway gen-key` (sinh MASTER_KEY), `notify-gateway migrate` (chỉ chạy migration).

## Bắt đầu sử dụng

1. **Tài khoản kênh** → *Thêm tài khoản*: chọn kênh, provider, nhập cấu hình + secret, đánh dấu *mặc định* → *Gửi thử*.
2. **Template** → tạo template (vd mã `otp` cho kênh `telegram`), *Xem trước* với dữ liệu mẫu.
3. **Ứng dụng client** → tạo client (vd `core-banking`), chọn kênh/template được phép → lưu **API key** (hiển thị 1 lần).
4. Ứng dụng gửi:
   ```bash
   curl -X POST http://localhost:8080/api/v1/notifications \
     -H "X-API-Key: ngw_..." -H "Content-Type: application/json" \
     -d '{"request_id":"A1","channel":"telegram","template":"otp","to":"123456789","data":{"name":"An","code":"9999"}}'
   ```
   hoặc đẩy cùng JSON (thêm `"client":"core-banking"`) vào topic Kafka / queue RabbitMQ `notify.requests`.
5. Theo dõi ở **Lịch sử gửi** / **Tổng quan**.

## Firewall egress

Chỉ máy gateway (hoặc proxy trong `OUTBOUND_PROXY`) cần ra Internet, tới:

| Kênh | Đích |
|---|---|
| Telegram | `api.telegram.org:443` |
| Zalo OA | `openapi.zalo.me:443`, `oauth.zaloapp.com:443` |
| Zalo ZNS | `business.openapi.zalo.me:443`, `oauth.zaloapp.com:443` |
| Viber | `chatapi.viber.com:443` |
| Email | SMTP server của bạn (`:587` / `:465` / `:25`) |
| SMS | domain API của nhà cung cấp SMS / `api.twilio.com:443` |
| Telegram user (MTProto) | TCP tới DC Telegram (149.154.160.0/20, 91.108.4.0/22, 91.108.56.0/22...) hoặc qua `socks5_proxy` của tài khoản; không đi qua `OUTBOUND_PROXY` |

Chiều vào từ Internet: chỉ cần mở `/webhooks/` (báo cáo giao tin của nhà cung cấp) qua reverse proxy.
Callback kết quả gọi tới hệ thống nội bộ, không đi qua `OUTBOUND_PROXY`.

`OUTBOUND_PROXY` áp dụng cho các provider HTTP (Telegram, Zalo, Viber, Twilio, HTTP API). SMTP
kết nối trực tiếp tới mail server – nên dùng mail relay nội bộ hoặc mở firewall riêng cho cổng SMTP.

## Mở rộng quy mô

`RUN_MODE=api|ingest|worker|all` – tách vai trò thành nhiều process/container dùng chung PostgreSQL.
Ví dụ: 2 × `api` sau load balancer, N × `ingest` (≤ số partition Kafka), M × `worker`.

## Phát triển

```bash
cargo test                 # unit test (template, mã hoá, CIDR, backoff, parse bản tin, ...)
cargo clippy
```
Cấu trúc mã nguồn: xem [docs/02-kien-truc.md](docs/02-kien-truc.md#2-thành-phần-bên-trong-gateway).
Thêm kênh/provider mới: implement trait `Provider` trong `src/channels/` và đăng ký ở `Registry::new()` –
form cấu hình trên web tự sinh từ `schema()`.
