# 03. Đặc tả bản tin & API tích hợp

Ứng dụng client có 3 cách gửi, **cùng một định dạng JSON**:

| Cách | Địa chỉ | Xác định client |
|---|---|---|
| Kafka | topic trong `KAFKA_TOPICS` (mặc định `notify.requests`) | trường `"client"` hoặc header Kafka `client` |
| RabbitMQ | queue trong `RABBITMQ_QUEUES` (mặc định `notify.requests`) | trường `"client"`, header AMQP `client` hoặc property `app_id` |
| REST | `POST /api/v1/notifications` | header `X-API-Key` (trường `client` trong body bị bỏ qua) |

## 1. Định dạng bản tin

```json
{
  "request_id": "ORD-2026-000123",
  "client": "core-banking",
  "channel": "telegram",
  "account": "tg-canhbao",
  "template": "otp",
  "to": ["123456789", "-1001234567890"],
  "data": { "name": "Nguyễn Văn A", "code": "123456", "amount": 1500000 },
  "priority": 1,
  "send_at": "2026-12-25T08:00:00+07:00",
  "max_attempts": 5,
  "metadata": { "customer_id": "C001" }
}
```

| Trường | Bắt buộc | Mô tả |
|---|---|---|
| `request_id` | khuyến nghị | Mã yêu cầu phía client. Gửi lại cùng `request_id` + người nhận sẽ **không gửi trùng**. Bỏ trống → gateway tự sinh UUID |
| `client` | broker: có | Mã ứng dụng client (khai báo ở màn hình *Ứng dụng client*) |
| `channel` | có | `telegram` \| `zalo` \| `viber` \| `email` \| `sms` |
| `account` | không | Mã tài khoản kênh. Bỏ trống → tài khoản **mặc định** của kênh |
| `template` | có* | Mã template. *Bắt buộc nếu client không được phép gửi nội dung tự do |
| `to` / `recipients` / `recipient` | có | 1 chuỗi hoặc mảng người nhận (chat_id, user_id, email, số điện thoại...) |
| `data` | không | Biến cho template (object). Zalo ZNS dùng làm `template_data` |
| `subject`, `body`, `format` | không | Nội dung tự do khi không dùng template; `format` = `text`/`html`/`markdown` |
| `priority` | không | 1 (cao nhất) – 9, mặc định 5 |
| `send_at` | không | Thời điểm gửi (RFC 3339). Bỏ trống/đã qua → gửi ngay |
| `max_attempts` | không | Số lần thử tối đa (mặc định `DEFAULT_MAX_ATTEMPTS`) |
| `metadata` | không | Dữ liệu tuỳ ý lưu kèm để tra cứu |

Định dạng người nhận theo provider:

| Provider | Người nhận |
|---|---|
| telegram_bot | `chat_id` (số; group/channel dạng `-100...`) hoặc `@channelusername` |
| zalo_oa | Zalo `user_id` theo OA |
| zalo_zns | Số điện thoại `09xxxxxxxx` hoặc `849xxxxxxxx` |
| viber_bot | Viber user id |
| smtp | địa chỉ email |
| twilio | `+849xxxxxxxx` (số bắt đầu bằng 0 được tự đổi sang +84) |
| http_api | tuỳ nhà cung cấp (biến `to` trong template body) |

## 2. REST API cho ứng dụng client

### Gửi
```http
POST /api/v1/notifications
X-API-Key: ngw_xxxxxxxx
Content-Type: application/json

{ "request_id": "ORD-1", "channel": "sms", "template": "otp", "to": "0912345678", "data": {"code": "123456"} }
```
Kết quả `202 Accepted`:
```json
{
  "request_id": "ORD-1",
  "accepted": [{ "recipient": "0912345678", "id": "4f0c...-uuid" }],
  "duplicates": []
}
```
`accepted` = đã nhận vào hàng đợi (chưa chắc đã gửi xong). `duplicates` = người nhận đã có từ trước với cùng `request_id`.

| Mã lỗi | Ý nghĩa |
|---|---|
| 401 | Thiếu/sai API key |
| 403 | Client bị tắt, IP không được phép, vi phạm chính sách (kênh/tài khoản/template/nội dung tự do) |
| 422 | Bản tin không hợp lệ (thiếu trường, template/tài khoản không tồn tại...) |
| 429 | Vượt giới hạn tin/phút của client |

### Tra cứu trạng thái
```http
GET /api/v1/notifications/{id}
GET /api/v1/requests/{request_id}
X-API-Key: ngw_xxxxxxxx
```
```json
{ "id": "...", "request_id": "ORD-1", "channel": "sms", "recipient": "0912345678",
  "status": "sent", "attempts": 1, "last_error": null, "provider_message_id": "abc",
  "created_at": "...", "sent_at": "..." }
```
`status`: `pending` (chờ/hẹn giờ) · `processing` · `retrying` · `sent` · `failed` · `cancelled`.
Client chỉ xem được bản tin của chính mình.

## 3. Ví dụ gửi

**curl**
```bash
curl -X POST http://gateway:8080/api/v1/notifications \
  -H "X-API-Key: $NGW_KEY" -H "Content-Type: application/json" \
  -d '{"request_id":"A1","channel":"telegram","template":"otp","to":"123456789","data":{"name":"An","code":"9999"}}'
```

**Kafka (kcat)**
```bash
echo '{"client":"core-banking","request_id":"A2","channel":"email","template":"sao-ke","to":"a@congty.vn","data":{"thang":"12/2026"}}' \
  | kcat -P -b kafka:9092 -t notify.requests
```

**RabbitMQ (Python pika)**
```python
ch.basic_publish(exchange="", routing_key="notify.requests",
    body=json.dumps({"client": "crm", "channel": "zalo", "account": "zns-cskh",
                     "template": "xac-nhan-don", "to": "0912345678",
                     "data": {"ten": "An", "ma_don": "DH01"}}),
    properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"))
```

**Java (Spring Kafka)**
```java
kafkaTemplate.send("notify.requests", requestId, objectMapper.writeValueAsString(Map.of(
    "client", "core-banking", "request_id", requestId, "channel", "sms",
    "template", "otp", "to", phone, "data", Map.of("code", otp))));
```

## 4. Template

Cú pháp Jinja2 (minijinja):
```
Xin chào {{ name }},
Tài khoản {{ so_tk|mask }} vừa {% if amount > 0 %}nhận{% else %}chuyển{% endif %} {{ amount|abs|money }}đ.
{% for item in items %}- {{ item.ten }}: {{ item.sl }}
{% endfor %}
{{ ghi_chu|default("") }}
```
- Thiếu biến → bản tin **thất bại** với lỗi rõ ràng (dùng `|default("...")` cho biến tuỳ chọn).
- `format=html`: giá trị biến được escape tự động.
- Telegram: `format=html` → parse_mode HTML; `markdown` → Markdown.

## 5. Cấu hình provider HTTP API (SMS brandname...)

Ví dụ một nhà cung cấp nhận JSON và trả `{"code":"100", "id": "..."}` khi thành công:

| Trường | Giá trị |
|---|---|
| url | `https://sms.nha-cung-cap.vn/api/send` |
| method | `POST` |
| content_type | `json` |
| headers | `{"Authorization": "Bearer {{ secrets.api_key }}"}` |
| body_template | `{"phone": {{ to\|tojson }}, "message": {{ text\|tojson }}, "brandname": "CONGTY", "request_id": {{ id\|tojson }}}` |
| success_path | `/code` |
| success_value | `100` |
| message_id_path | `/id` |
| secrets.api_key | (API key của nhà cung cấp) |

Biến có sẵn: `to`, `subject`, `text` (nội dung đã render), `format`, `data`, `id` (UUID bản tin),
`config`, `secrets`. Dùng `|tojson` để chèn chuỗi an toàn vào JSON. `content_type=form` gửi các
trường của object JSON dưới dạng form; `method=GET` gửi dưới dạng query string.

## 6. Bổ sung giai đoạn 2

- Trường mới trong bản tin: `attachments`, `fallback`, `category`. Phản hồi có thêm `suppressed`.
- `POST /api/v1/suppressions`: ứng dụng báo opt-out.
- `GET /api/v1/notifications/{id}` có thêm `delivery_status`, `delivered_at`, `seen_at`.
- Callback kết quả (webhook ký HMAC, topic/queue `notify.results`), URL nhận DLR `/webhooks/{account}`, `/metrics`.

Chi tiết và ví dụ: [05-giai-doan-2.md](05-giai-doan-2.md).
