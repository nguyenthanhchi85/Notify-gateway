# 02. Kiến trúc & thiết kế

## 1. Sơ đồ tổng thể

```
        MẠNG NỘI BỘ (không ra Internet)                 │  DMZ / vùng egress        │  INTERNET
                                                         │                           │
 ┌──────────────┐   Kafka topic                          │                           │
 │ Core banking │──▶ notify.requests ─┐                  │                           │
 └──────────────┘                     │                  │                           │
 ┌──────────────┐   RabbitMQ queue    │   ┌──────────────┴───────────────┐          │  api.telegram.org
 │     CRM      │──▶ notify.requests ─┼──▶│        NOTIFY GATEWAY        │──(proxy)─┼─▶ openapi.zalo.me
 └──────────────┘                     │   │  Ingest → PostgreSQL → Worker│          │  business.openapi.zalo.me
 ┌──────────────┐   REST + API key    │   │  Admin web / REST API        │          │  chatapi.viber.com
 │  App khác    │──▶ POST /api/v1/... ┘   └──────────────┬───────────────┘          │  SMTP server
 └──────────────┘                                        │        │                  │  SMS gateway
                                                         │   ┌────▼─────┐            │
 ┌──────────────┐  HTTPS (admin)                         │   │PostgreSQL│            │
 │ Quản trị viên│──────────────────────────────────────▶ │   └──────────┘            │
 └──────────────┘                                        │                           │
```

Firewall: chỉ máy chủ gateway (hoặc forward proxy của nó) được ra Internet tới **danh sách domain
cố định** của các nhà cung cấp. Mọi máy chủ khác chỉ cần kết nối tới broker/gateway trong nội bộ.

## 2. Thành phần bên trong gateway

```
src/
├── main.rs            khởi động, RUN_MODE, graceful shutdown, lệnh migrate / gen-key
├── config.rs          cấu hình qua biến môi trường
├── ingest/
│   ├── mod.rs         validate + chính sách client + ghi DB (dùng chung cho 3 nguồn)
│   ├── kafka.rs       consumer Kafka (rdkafka), commit thủ công
│   └── rabbitmq.rs    consumer RabbitMQ (lapin), ack thủ công
├── dispatcher.rs      claim job (SKIP LOCKED) → render → gửi → ghi attempt → retry/backoff; bảo trì
├── channels/
│   ├── mod.rs         trait Provider, Registry, schema form động, phân loại lỗi
│   ├── telegram.rs    Telegram Bot API
│   ├── zalo.rs        Zalo OA + ZNS + tự refresh token
│   ├── viber.rs       Viber Bot API
│   ├── email.rs       SMTP (lettre, pool, cache transport)
│   ├── sms.rs         Twilio
│   └── http_api.rs    provider tuỳ biến (SMS brandname VN, ...)
├── template.rs        minijinja, filter money/mask, strict undefined
├── crypto.rs          AES-256-GCM secret, Argon2id, API key
├── ratelimit.rs       giới hạn theo tài khoản (tin/giây) & theo client (tin/phút)
├── api/
│   ├── mod.rs         router, lỗi, IP allowlist, audit
│   ├── auth.rs        đăng nhập JWT, extractor AdminAuth / ClientAuth
│   ├── client_api.rs  REST cho ứng dụng client
│   ├── admin.rs       tài khoản, template, client, người dùng, audit, rejects
│   └── notifications.rs lịch sử, chi tiết, gửi lại, huỷ, gửi thủ công, thống kê
└── web/index.html     giao diện quản trị (SPA thuần, nhúng vào binary)
```

## 3. Luồng xử lý

### 3.1. Ingest
```
Bản tin (Kafka/RabbitMQ/REST)
  → parse JSON              ── lỗi ──▶ inbound_rejects, ack (không chặn queue)
  → xác định client         ── không hợp lệ ──▶ inbound_rejects
  → chính sách: kênh, template/nội dung tự do, số người nhận
  → xác định tài khoản (chỉ định hoặc mặc định của kênh), chính sách tài khoản, rate limit
  → kiểm tra template tồn tại & đang bật
  → INSERT 1 dòng / người nhận (ON CONFLICT idempotency_key DO NOTHING)
  → COMMIT → ack/commit offset → đánh thức dispatcher
DB lỗi → KHÔNG ack, thử lại sau (at-least-once)
```

### 3.2. Dispatch
```
loop:
  UPDATE ... SET status='processing', attempts+1, locked_until=now()+timeout
  WHERE id IN (SELECT ... WHERE status IN (pending,retrying) AND next_attempt_at<=now()
               ORDER BY priority, next_attempt_at LIMIT n FOR UPDATE SKIP LOCKED)
  với mỗi job (song song, tối đa WORKER_CONCURRENCY):
     render template (lần đầu) → lưu subject/body đã render
     lấy tài khoản, giải mã secret, chờ rate limit
     provider.send()
     ghi notification_attempts
     OK            → status = sent
     lỗi tạm thời  → status = retrying, next_attempt_at = now + backoff (+retry_after)
     lỗi vĩnh viễn / hết lượt → status = failed
bảo trì mỗi 30s: processing quá hạn → retrying; mỗi giờ: xoá dữ liệu quá RETENTION_DAYS
```

### 3.3. Vòng đời trạng thái
```
            ┌────────────── retry (admin) ───────────────┐
            ▼                                            │
pending ─▶ processing ─▶ sent                            │
   │          │                                          │
   │          ├─▶ retrying ─▶ processing ─▶ ...          │
   │          │      │                                   │
   │          └──────┴─▶ failed ─────────────────────────┤
   └──────────┴─────────▶ cancelled (admin) ─────────────┘
```

## 4. Mô hình dữ liệu (PostgreSQL)

| Bảng | Nội dung chính |
|---|---|
| `admin_users` | tài khoản quản trị, role, hash Argon2id |
| `clients` | ứng dụng client, hash API key, chính sách (kênh/tài khoản/template/IP/rate/raw) |
| `channel_accounts` | tài khoản gửi: kênh, provider, `config` (JSON), `secrets_enc` (AES-GCM), mặc định, rate/giây |
| `templates` | (code, channel) duy nhất; subject, body, format, provider_template_id, sample_data, version |
| `notifications` | 1 dòng/người nhận: nguồn, client, IP, kênh, tài khoản, template, data, nội dung đã render, trạng thái, số lần thử, lịch, lỗi, message id NCC |
| `notification_attempts` | từng lần gửi: thành công?, có thể thử lại?, lỗi, phản hồi NCC, thời gian xử lý |
| `inbound_rejects` | bản tin bị từ chối + lý do |
| `audit_logs` | thao tác quản trị: actor, hành động, đối tượng, chi tiết, IP |

Chỉ mục quan trọng: `notifications_due_idx` (partial index trên các job đang chờ – giữ nhỏ dù bảng
lớn), các index theo `created_at`, `status`, `channel`, `client_code`, `recipient`, `request_id`.

## 5. Bảo mật

- **Secret tài khoản kênh**: mã hoá AES-256-GCM, khoá `MASTER_KEY` (32 byte) chỉ nằm trong biến
  môi trường / secret manager, không nằm trong DB. API chỉ trả **tên** các secret đã đặt.
  Mất `MASTER_KEY` = phải nhập lại secret.
- **API key client**: chỉ lưu SHA-256, hiển thị 1 lần khi tạo/xoay.
- **Mật khẩu admin**: Argon2id. JWT ký HMAC (`JWT_SECRET`), kiểm tra lại user còn bật ở mỗi request.
- Bot token Telegram nằm trong URL → lỗi mạng được log **không kèm URL**.
- Giao diện: escape mọi dữ liệu hiển thị; header `X-Frame-Options: DENY`, `nosniff`.
- Nên đặt gateway sau reverse proxy HTTPS (nginx/Traefik), bật `TRUST_PROXY_HEADERS=true` để lấy IP thật.
- Firewall egress: chỉ mở các domain trong bảng ở `README.md`, hoặc đặt `OUTBOUND_PROXY`.

## 6. Triển khai & mở rộng

- Nhỏ: 1 container `RUN_MODE=all` + PostgreSQL.
- Lớn: tách `RUN_MODE=api` (sau load balancer), `RUN_MODE=ingest` (theo số partition Kafka),
  `RUN_MODE=worker` (nhiều bản sao). Tất cả dùng chung PostgreSQL.
- Kafka: số instance ingest ≤ số partition của topic. Thứ tự trong 1 partition được giữ ở ingest;
  gửi đi có thể song song (thứ tự gửi không đảm bảo – dùng `priority` cho tin quan trọng).
- Lưu ý: rate limit (theo tài khoản và client) được tính **trong từng process**; khi chạy N worker,
  giới hạn thực tế ≈ N × cấu hình. Giai đoạn 2: rate limit phân tán bằng PostgreSQL/Redis.

## 7. Bổ sung giai đoạn 2

Module mới: `alerts` (cảnh báo tích hợp), `events` (outbox callback/broker kết quả), `metrics`
(Prometheus), `settings` (cài đặt lưu DB: giờ yên lặng, cảnh báo, duyệt template), `totp` (2FA),
`channels/telegram_user` (MTProto), `api/sso` (LDAP, OIDC), `api/webhooks` (DLR, `/metrics`),
`api/reports` (Excel).

Bảng mới (migration `0002_phase2.sql`): `settings`, `suppressions`, `attachments`, `notification_keys`
(chống trùng `request_id`), `result_events` (outbox sự kiện), `delivery_events` (DLR gốc),
`telegram_sessions` (phiên MTProto, mã hoá), `oidc_states`. `notifications` được partition theo tháng
trên `created_at`.

Luồng gửi bổ sung: kiểm tra danh sách chặn → giờ yên lặng (hoãn) → template đã duyệt → chọn tài khoản
(xoay vòng sang tài khoản dự phòng theo lượt thử) → gửi → ghi kết quả + sự kiện trong cùng transaction
→ thất bại hẳn thì tạo tin fallback (kênh tiếp theo). Xem [05-giai-doan-2.md](05-giai-doan-2.md).
