# 05. Giai đoạn 2 – các chức năng mở rộng

Tài liệu này mô tả các chức năng ở mục 6 của [01-phan-tich-yeu-cau.md](01-phan-tich-yeu-cau.md):
cách hoạt động, cách cấu hình, và những gì đã/ chưa kiểm chứng.

| # | Chức năng | Trạng thái |
|---|---|---|
| 1 | Telegram tài khoản người dùng (MTProto) | Đã code. **Chưa thử với Telegram thật** (môi trường dev không ra được mạng Telegram) |
| 2 | Tệp đính kèm | Đã code và kiểm thử (Telegram sendDocument, SMS HTTP API qua giả lập). Email: theo tài liệu lettre, chưa gửi SMTP thật |
| 3 | Callback kết quả (webhook + Kafka/RabbitMQ) | Đã kiểm thử: webhook có chữ ký HMAC, queue RabbitMQ `notify.results` |
| 4 | Báo cáo giao tin (DLR) | Đã kiểm thử: HTTP API (form, query), chữ ký Viber. Zalo / Twilio: viết theo tài liệu, chưa nhận DLR thật |
| 5 | Failover tài khoản & fallback kênh (ZNS → SMS) | Đã kiểm thử |
| 6 | Prometheus, OpenTelemetry, cảnh báo | Đã kiểm thử `/metrics` và cảnh báo qua Telegram (giả lập). OTel build được (feature `otel`), chưa nối collector thật |
| 7 | SSO (LDAP/AD, OIDC) và 2FA | 2FA đã kiểm thử. LDAP, OIDC: **chưa thử với máy chủ thật** |
| 8 | Danh sách chặn, giờ yên lặng | Đã kiểm thử |
| 9 | Duyệt template 2 bước (maker–checker) | Đã kiểm thử |
| 10 | Partition theo tháng, xuất Excel | Migration đã chạy trên DB có dữ liệu; Excel đã kiểm thử |

Nâng cấp từ giai đoạn 1: chỉ cần chạy bản mới. Migration `0002_phase2.sql` tự chạy khi khởi động,
chuyển bảng `notifications` sang dạng partition và **giữ nguyên dữ liệu cũ**. Nên sao lưu DB trước,
vì bước này chép lại toàn bộ bảng (bảng lớn sẽ mất vài phút và khoá bảng trong lúc chép).

---

## 1. Telegram tài khoản người dùng (provider `telegram_user`)

Dùng khi cần nhắn từ tài khoản cá nhân/nhân viên tới người chưa từng chat với bot.

- Cấu hình tài khoản: `api_id`, `api_hash` (lấy ở my.telegram.org), số điện thoại của tài khoản,
  tuỳ chọn `socks5_proxy`.
- Đăng nhập trên web: *Tài khoản kênh → Đăng nhập TG*. Telegram gửi mã vào app/SMS, nhập mã;
  nếu tài khoản bật mật khẩu 2 lớp thì nhập thêm mật khẩu.
- Phiên đăng nhập (auth key) được **mã hoá AES-256-GCM** và lưu trong bảng `telegram_sessions`.
  Đăng xuất trên web sẽ huỷ phiên ở phía Telegram và xoá khỏi DB.
- Người nhận: `@username`, số điện thoại (`+84...` hoặc `0...`, được thêm vào danh bạ để tra cứu)
  hoặc id số đã từng nhắn trong phiên chạy hiện tại.
- Hỗ trợ đính kèm (ảnh gửi dạng photo, tệp khác gửi dạng document).

**Mạng:** MTProto đi **TCP trực tiếp** tới data center của Telegram, không đi qua `OUTBOUND_PROXY`
(proxy HTTP). Có hai cách:
- mở firewall tới dải IP DC Telegram (149.154.160.0/20, 91.108.4.0/22, 91.108.56.0/22...), hoặc
- đặt `socks5_proxy` cho tài khoản để đi qua SOCKS5 proxy có kiểm soát.

**Rủi ro:** Telegram hạn chế tài khoản cá nhân gửi hàng loạt tới người lạ (có thể khoá tài khoản).
Chỉ nên dùng cho lưu lượng nhỏ. Lỗi `FLOOD_WAIT` được tự động chờ đúng số giây Telegram yêu cầu.

## 2. Tệp đính kèm

```json
"attachments": [
  { "name": "saoke-12-2026.pdf", "content_type": "application/pdf", "content_base64": "JVBERi0xLjQ..." }
]
```

- Bật cho từng ứng dụng: *Ứng dụng client → Cho phép gửi tệp đính kèm*, kèm giới hạn tổng dung lượng
  mỗi yêu cầu (mặc định 5 MB). Tối đa 10 tệp/yêu cầu.
- Kênh hỗ trợ: email (SMTP), Telegram (bot và user), SMS qua provider HTTP API (biến
  `attachments` trong body template, mỗi phần tử có `name`, `content_type`, `base64`).
  Kênh khác → từ chối ngay khi nhận (422).
- Tệp lưu một lần trong bảng `attachments` (khử trùng theo SHA-256), bị xoá khi quá `RETENTION_DAYS`
  không dùng tới.
- Giới hạn kích thước body HTTP: `MAX_BODY_BYTES` (mặc định 16 MB, base64 làm tăng ~33%).

## 3. Callback kết quả

Khi bản tin đổi trạng thái, gateway phát **sự kiện**:

| Sự kiện | Khi nào |
|---|---|
| `sent` | nhà cung cấp đã nhận tin |
| `failed` | thất bại hẳn (hết lượt thử hoặc lỗi vĩnh viễn) |
| `suppressed` | người nhận nằm trong danh sách chặn |
| `cancelled` | admin huỷ |
| `delivered` / `seen` / `undelivered` | báo cáo giao tin từ nhà cung cấp (mục 4) |

Sự kiện được ghi vào bảng `result_events` **trong cùng transaction** với việc đổi trạng thái
(outbox), rồi một tiến trình nền đẩy đi. Đảm bảo ít nhất một lần (at-least-once): người nhận
phải chịu được việc nhận trùng (dùng `notification_id` + `event` làm khoá).

**Webhook cho từng ứng dụng** (*Ứng dụng client → Callback kết quả*):

```
POST <callback_url>
Content-Type: application/json
X-Notify-Event: sent
X-Notify-Timestamp: 1798000000
X-Notify-Signature: sha256=<hex(HMAC-SHA256(secret, timestamp + "." + body))>

{"event":"sent","notification_id":"...","request_id":"ORD-1","client":"core-banking","channel":"telegram",
 "recipient":"123","account":"tg-main","template":"otp","attempts":1,"error":null,
 "provider_message_id":"42","metadata":{...},"parent_id":null,"timestamp":"2026-12-21T15:56:09Z"}
```

Kiểm tra chữ ký (Python):
```python
expected = "sha256=" + hmac.new(secret, f"{ts}.{body}".encode(), hashlib.sha256).hexdigest()
ok = hmac.compare_digest(expected, request.headers["X-Notify-Signature"]) and abs(time.time() - ts) < 300
```

Sự kiện `failed` có thêm `"fallback": {"notification_id": ..., "channel": "sms"}` nếu đã chuyển sang kênh dự phòng.

Webhook trả 2xx là thành công; lỗi được thử lại theo backoff (tối đa 12 lần, tới ~1 giờ/lần), sau đó
đánh dấu `failed` (có cảnh báo). Webhook gọi **trực tiếp** (không qua `OUTBOUND_PROXY`) vì đích là hệ thống nội bộ.

**Qua broker:** đặt `RESULTS_KAFKA_TOPIC=notify.results` (dùng cấu hình Kafka hiện có, key = `request_id`)
và/hoặc `RESULTS_RABBITMQ_QUEUE=notify.results` (queue durable, publisher confirm). Mọi sự kiện của
mọi ứng dụng đều được đẩy lên đây.

## 4. Báo cáo giao tin (delivery report – DLR)

Mỗi tài khoản kênh có URL riêng (xem ở *Tài khoản kênh → Webhook DLR*, cần đặt `PUBLIC_BASE_URL`):

```
https://notify.example.vn/webhooks/<mã tài khoản>?token=<token ngẫu nhiên của tài khoản>
```

Đây là **đường duy nhất cần mở từ Internet vào** (đặt reverse proxy chỉ cho `/webhooks/`).
Token sai → 404. Nếu nhà cung cấp có ký, chữ ký được kiểm tra:

| Provider | Sự kiện | Kiểm tra |
|---|---|---|
| Viber | `delivered`, `seen`, `failed` | `X-Viber-Content-Signature` (HMAC-SHA256 bằng auth token). Nút "Đăng ký với Viber" gọi `set_webhook` |
| Zalo OA / ZNS | `user_received_message`, `user_seen_message` | `X-ZEvent-Signature` nếu khai báo secret `oa_secret_key`. Khai báo URL trong trang ứng dụng Zalo |
| Twilio | `MessageStatus` = delivered / read / undelivered / failed | `X-Twilio-Signature`. URL tự gửi kèm mỗi tin (`StatusCallback`) |
| SMS HTTP API | tuỳ cấu hình | token trong URL. Cấu hình `dlr_id_path`, `dlr_status_path`, `dlr_delivered_values`, `dlr_failed_values`; đọc từ JSON (đường dẫn `/a/b`), form hoặc query string; GET hoặc POST |

Kết quả: cột `delivery_status` (`sent` → `delivered` → `seen`, hoặc `undelivered`), `delivered_at`,
`seen_at` trên bản tin; bản gốc lưu ở `delivery_events`; phát sự kiện callback tương ứng.
Trạng thái không bị lùi (đã `seen` thì `delivered` đến sau không ghi đè).

## 5. Failover tài khoản và fallback kênh

**Failover tài khoản** (cùng kênh): *Tài khoản kênh → Tài khoản dự phòng*, ví dụ `sms-viettel` dự phòng
`sms-vnpt`. Lần thử 1 dùng tài khoản chính, lần thử 2 dùng tài khoản dự phòng thứ nhất, cứ thế xoay vòng;
tài khoản đang tắt được bỏ qua. Khi có dự phòng, khoảng chờ giữa các lần thử được rút ngắn về `RETRY_BASE_SECONDS`.

**Fallback kênh** (do ứng dụng chỉ định trong bản tin, tối đa 3 bước):

```json
{
  "channel": "zalo", "account": "zns-main", "template": "otp_zns", "recipients": ["0912345678"],
  "data": {"otp": "123456"},
  "fallback": [
    { "channel": "sms", "template": "otp_sms" },
    { "channel": "email", "template": "otp_mail", "to": "a@example.vn" }
  ]
}
```

- Mỗi bước được kiểm tra chính sách client **ngay khi nhận** (kênh/tài khoản/template được phép).
- Khi tin chính thất bại hẳn, gateway tạo tin mới (`parent_id` trỏ về tin gốc, `source = fallback`) cho
  bước tiếp theo. Người nhận giữ nguyên nếu không có `to` (`to` chỉ dùng khi có 1 người nhận).
- Trường của bước: `channel`, `account`, `template` hoặc `subject`/`body`, `to`, `data` (mặc định dùng `data` của tin gốc).
- Tin bị chặn (blacklist) **không** kích hoạt fallback.

## 6. Giám sát: Prometheus, OpenTelemetry, cảnh báo

`GET /metrics` (định dạng Prometheus; nếu đặt `METRICS_TOKEN` thì cần `Authorization: Bearer <token>`):

| Metric | Loại | Ý nghĩa |
|---|---|---|
| `notify_ingested_total{source,channel}` | counter | bản tin nhận vào |
| `notify_rejected_total{source}` | counter | bản tin bị từ chối |
| `notify_send_total{channel,provider,result}` | counter | kết quả gửi: success / retry / failed / suppressed |
| `notify_send_duration_seconds{channel}` | histogram | thời gian gọi nhà cung cấp |
| `notify_result_events_total{result}` | counter | callback ok / error |
| `notify_delivery_reports_total{provider,event}` | counter | DLR nhận được |
| `notify_alerts_total{kind}` | counter | cảnh báo đã phát |
| `notify_queue_depth{status,channel}` | gauge | tin đang chờ / đang gửi |
| `notify_queue_oldest_due_seconds` | gauge | tin đến hạn lâu nhất chưa gửi |
| `notify_result_events_pending` | gauge | callback đang chờ |
| `notify_account_enabled{account}` | gauge | tài khoản bật/tắt |

Counter tính theo từng process. Khi chạy nhiều instance, Prometheus cộng lại (`sum by`).
Luật cảnh báo mẫu: [`deploy/prometheus-alerts.yml`](../deploy/prometheus-alerts.yml).

**OpenTelemetry:** build với `cargo build --release --features otel`, đặt
`OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318` (OTLP/HTTP), tuỳ chọn `OTEL_SERVICE_NAME`.
Span của `tracing` (request HTTP, ...) được xuất sang collector.

**Cảnh báo tích hợp** (không cần Prometheus) – *Cài đặt → Cảnh báo vận hành*: chọn tài khoản gửi
(ví dụ nhóm Telegram vận hành) và người nhận. Mỗi phút kiểm tra:
- tỷ lệ thất bại theo kênh vượt ngưỡng (với số tin tối thiểu) trong cửa sổ thời gian;
- số tin đến hạn chưa gửi quá 1 phút vượt ngưỡng;
- callback tồn đọng, callback bị bỏ;
- access token Zalo sắp hết hạn mà chưa làm mới được.

Mỗi loại cảnh báo không lặp lại trong thời gian chờ. Nhiều instance chỉ một instance đánh giá
(advisory lock).

Ngoài ra tiến trình nền **chủ động làm mới access token Zalo** khi còn dưới 2 giờ (mỗi 10 phút kiểm tra).

## 7. Đăng nhập: 2FA, LDAP/AD, OIDC

**2FA (TOTP):** mỗi người tự bật ở link *2FA* góc dưới menu: quét QR bằng Google/Microsoft
Authenticator, nhập mã để xác nhận. Đăng nhập sau đó cần mã 6 số. Admin có thể *Đặt lại 2FA* cho
người mất điện thoại. Khoá TOTP được mã hoá bằng `MASTER_KEY`.

**LDAP / Active Directory:**
```
LDAP_URL=ldaps://dc01.corp.local:636
LDAP_BIND_DN=CN=svc-notify,OU=Service,DC=corp,DC=local
LDAP_BIND_PASSWORD=...
LDAP_BASE_DN=DC=corp,DC=local
LDAP_USER_FILTER=(&(objectClass=user)(sAMAccountName={username}))
LDAP_ROLE_GROUPS=admin=CN=Notify-Admins,OU=Groups,DC=corp,DC=local;operator=Notify-Operators;viewer=Domain Users
LDAP_DEFAULT_ROLE=          # để trống = không thuộc nhóm nào thì không cho đăng nhập
```
Người dùng nhập tên/mật khẩu domain trên form đăng nhập thường. Vai trò lấy theo `memberOf`
(khớp DN đầy đủ hoặc CN), cập nhật mỗi lần đăng nhập. User cục bộ trùng tên luôn đăng nhập
bằng mật khẩu cục bộ (không bị LDAP chiếm).

**OIDC (Keycloak, Azure AD/Entra ID, ADFS, Google...):**
```
OIDC_ISSUER=https://sso.corp.local/realms/corp
OIDC_CLIENT_ID=notify-gateway
OIDC_CLIENT_SECRET=...
OIDC_REDIRECT_URL=https://notify.corp.local/api/auth/oidc/callback   # mặc định PUBLIC_BASE_URL + đường này
OIDC_USERNAME_CLAIM=preferred_username
OIDC_ROLE_CLAIM=groups
OIDC_ROLE_MAP=admin=notify-admins;operator=notify-ops
OIDC_DEFAULT_ROLE=viewer
OIDC_BUTTON_LABEL=Đăng nhập SSO
```
Luồng authorization code + PKCE; kiểm tra chữ ký id_token qua JWKS, `iss`, `aud`, `nonce`.
2FA do IdP đảm nhiệm.

## 8. Danh sách chặn và giờ yên lặng

**Danh sách chặn** (*Danh sách chặn*): thêm từng mục hoặc dán cả danh sách, theo kênh hoặc mọi kênh,
có thể đặt ngày hết hạn. Số điện thoại chuẩn hoá về `84xxxxxxxxx`, email về chữ thường.
Ứng dụng tự báo opt-out:

```
POST /api/v1/suppressions      X-API-Key: ...
{ "channel": "sms", "recipients": ["0912345678"], "reason": "khách nhắn TC" }
```

Người nhận bị chặn: bản tin vẫn được ghi (trạng thái `suppressed`, có trong `accepted` và
`suppressed` của phản hồi) nhưng không gửi. Danh sách được kiểm tra lại ngay trước khi gửi, nên
chặn sau khi tin đã vào hàng đợi vẫn có hiệu lực.

**Giờ yên lặng** (*Cài đặt*): ví dụ 21:00–08:00 (+07:00) cho tin `marketing`. Tin đến trong khung giờ
được giữ lại tới giờ kết thúc, không tốn lượt thử. Loại tin lấy từ template (`category`) hoặc từ trường
`category` của bản tin khi gửi nội dung tự do. Mặc định là `transactional` (không bị giữ).

## 9. Duyệt template 2 bước (maker–checker)

Bật ở *Cài đặt → Duyệt template*. Khi bật:
- Template mới ở trạng thái **Chờ duyệt**, chưa dùng được (gửi bằng template này → 422).
- Sửa template đã duyệt: thay đổi lưu ở `pending_changes`, **bản đang dùng vẫn gửi bình thường** cho tới khi được duyệt.
- Người duyệt phải là **admin khác** người đề xuất. Màn hình duyệt hiển thị so sánh cũ/mới.
- Từ chối: bỏ thay đổi đề xuất (hoặc xoá template mới chưa từng được duyệt).
- Mọi thao tác ghi nhật ký quản trị (người đề xuất, người duyệt, nội dung thay đổi).

## 10. Partition theo tháng và báo cáo Excel

- `notifications` partition theo `created_at`, mỗi tháng một bảng `notifications_YYYY_MM`
  (+ `notifications_default`). Tiến trình bảo trì tạo trước partition cho 2 tháng tới, mỗi giờ.
- Hết hạn lưu (`RETENTION_DAYS`): **DROP cả partition** của tháng đã quá hạn (nhanh, không phình bảng),
  trừ khi còn tin chưa xử lý xong. Các bảng phụ dọn bằng DELETE.
- Chống trùng `request_id` dùng bảng riêng `notification_keys` (không partition). Khoá cũ hơn
  `RETENTION_DAYS` bị xoá, nên gửi lại `request_id` cũ hơn mốc đó sẽ được coi là yêu cầu mới.
- Excel: *Lịch sử gửi → ⬇ Excel* (chi tiết theo bộ lọc, tối đa 200.000 dòng) và *Báo cáo Excel*
  (tổng hợp theo ngày/kênh, theo ứng dụng, theo tài khoản, lỗi thường gặp). API:
  `GET /api/reports/notifications.xlsx?<bộ lọc lịch sử>`, `GET /api/reports/summary.xlsx?from=&to=`.
