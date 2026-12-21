# 01. Phân tích & đặc tả yêu cầu – Notify Gateway

## 1. Bối cảnh và mục tiêu

Trong hệ thống nội bộ có nhiều ứng dụng (core banking, CRM, ERP, hệ thống giám sát...) cần gửi
thông báo ra bên ngoài qua **Telegram, Zalo, Viber, Email, SMS**. Nếu mỗi ứng dụng tự kết nối
Internet để gửi thì:

- Phải mở firewall cho **nhiều máy chủ** ra Internet → tăng bề mặt tấn công.
- Không biết máy chủ nào đang gửi **cái gì, cho ai** → nguy cơ rò rỉ dữ liệu (data exfiltration).
- Thông tin tài khoản (bot token, mật khẩu SMTP, API key SMS) bị rải rác ở nhiều nơi.
- Mỗi ứng dụng tự xử lý retry, template, rate limit → trùng lặp, không đồng nhất.

**Mục tiêu:** xây dựng **Notify Gateway** – điểm ra (egress) **duy nhất** cho mọi thông báo:

1. Các máy chủ nội bộ **không cần ra Internet**; chỉ gửi yêu cầu vào gateway qua
   **Kafka / RabbitMQ / REST API** trong mạng nội bộ.
2. Chỉ gateway được phép kết nối ra ngoài (có thể đi qua forward proxy chỉ mở các domain cần).
3. Mọi bản tin được **ghi lại đầy đủ**: ai gửi (client nào, IP nào), gửi gì (nội dung sau render),
   gửi cho ai, qua tài khoản nào, kết quả từng lần thử.
4. Quản trị tập trung trên web: tài khoản gửi, template, ứng dụng client và chính sách.

## 2. Các bên liên quan (actors)

| Actor | Mô tả |
|---|---|
| Ứng dụng client (producer) | Hệ thống nội bộ gửi yêu cầu thông báo qua Kafka / RabbitMQ / REST |
| Quản trị viên (admin) | Cấu hình tài khoản kênh, template, client, người dùng; xem audit |
| Vận hành viên (operator) | Theo dõi, gửi lại, huỷ, gửi thủ công, gửi thử |
| Người xem (viewer) | Chỉ xem lịch sử, thống kê |
| Nhà cung cấp kênh | Telegram Bot API, Zalo OA/ZNS, Viber Bot, SMTP server, SMS gateway |
| Đội an ninh / kiểm toán | Tra cứu lịch sử, audit log, bản tin bị từ chối |

## 3. Yêu cầu chức năng

### 3.1. Tiếp nhận yêu cầu (Ingest)

| Mã | Yêu cầu | Trạng thái |
|---|---|---|
| F-IN-01 | Lắng nghe **nhiều topic Kafka** (consumer group, commit offset thủ công sau khi lưu DB) | ✅ |
| F-IN-02 | Lắng nghe **nhiều queue RabbitMQ** (prefetch, ack thủ công sau khi lưu DB) | ✅ |
| F-IN-03 | **REST API** `POST /api/v1/notifications` cho ứng dụng không dùng broker, xác thực bằng API key | ✅ |
| F-IN-04 | Định dạng bản tin JSON thống nhất cho cả 3 nguồn (xem `03-dac-ta-api.md`) | ✅ |
| F-IN-05 | Một yêu cầu có thể gửi cho **nhiều người nhận**; mỗi người nhận là 1 bản ghi theo dõi riêng | ✅ |
| F-IN-06 | **Chống gửi trùng (idempotency)** theo `client + request_id + channel + recipient` | ✅ |
| F-IN-07 | **Hẹn giờ gửi** (`send_at`) | ✅ |
| F-IN-08 | **Độ ưu tiên** 1–9 (OTP ưu tiên hơn tin marketing) | ✅ |
| F-IN-09 | Bản tin sai định dạng / vi phạm chính sách được lưu vào **bảng từ chối** (không mất, không chặn queue) | ✅ |
| F-IN-10 | Đảm bảo **at-least-once**: chỉ ack/commit sau khi đã ghi PostgreSQL; DB lỗi → không ack, thử lại | ✅ |
| F-IN-11 | Tra cứu trạng thái qua API: theo `id` hoặc theo `request_id` | ✅ |

### 3.2. Kiểm soát egress – chính sách ứng dụng client

| Mã | Yêu cầu | Trạng thái |
|---|---|---|
| F-PL-01 | Mỗi ứng dụng là 1 **client** có mã, API key riêng (chỉ lưu SHA-256, hiển thị 1 lần), có thể xoay vòng key | ✅ |
| F-PL-02 | Giới hạn **kênh** được phép dùng | ✅ |
| F-PL-03 | Giới hạn **tài khoản gửi** được phép dùng | ✅ |
| F-PL-04 | Giới hạn **template** được phép dùng | ✅ |
| F-PL-05 | **Cấm nội dung tự do** (mặc định): client chỉ được gửi theo template đã duyệt → không thể dùng gateway để đẩy dữ liệu tuỳ ý ra ngoài | ✅ |
| F-PL-06 | **IP allowlist** (IP/CIDR) cho REST API | ✅ |
| F-PL-07 | **Rate limit** theo client (tin/phút) và số người nhận tối đa / yêu cầu | ✅ |
| F-PL-08 | Bản tin từ broker bắt buộc khai báo client hợp lệ (`BROKER_REQUIRE_CLIENT=true`) | ✅ |
| F-PL-09 | Gateway có thể đi qua **forward proxy** (`OUTBOUND_PROXY`) để firewall chỉ mở cho proxy | ✅ |

### 3.3. Gửi tin (Dispatch)

| Mã | Yêu cầu | Trạng thái |
|---|---|---|
| F-DS-01 | **Telegram Bot** (sendMessage, HTML/Markdown, tự chia tin > 4096 ký tự, topic group) | ✅ |
| F-DS-02 | **Zalo OA** (tin tư vấn/giao dịch/truyền thông tới user_id) | ✅ |
| F-DS-03 | **Zalo ZNS** (tin theo template đã duyệt tới số điện thoại) | ✅ |
| F-DS-04 | **Tự động refresh access token Zalo** và lưu lại refresh token mới (chống refresh trùng giữa các worker) | ✅ |
| F-DS-05 | **Viber Bot** (REST Bot API) | ✅ |
| F-DS-06 | **Email SMTP** (STARTTLS/TLS, text/HTML, pool kết nối) – tài khoản người dùng hoặc tài khoản dịch vụ | ✅ |
| F-DS-07 | **SMS**: Twilio có sẵn; **HTTP API tuỳ biến** để tích hợp SMS brandname Viettel/VNPT/FPT/eSMS/SpeedSMS... không cần viết code | ✅ |
| F-DS-08 | **HTTP API tuỳ biến** dùng được cho mọi kênh (Viber Business qua đối tác, email API, API nội bộ…) | ✅ |
| F-DS-09 | **Retry** với exponential backoff + jitter; tôn trọng `retry_after` của nhà cung cấp | ✅ |
| F-DS-10 | Phân loại lỗi: **tạm thời** (mạng, 5xx, 429) → thử lại; **vĩnh viễn** (4xx, sai người nhận, thiếu biến template) → dừng | ✅ |
| F-DS-11 | **Rate limit theo tài khoản gửi** (tin/giây) | ✅ |
| F-DS-12 | Chạy **nhiều instance** song song an toàn (`FOR UPDATE SKIP LOCKED`), tự phục hồi job bị treo khi worker chết | ✅ |
| F-DS-13 | Lưu **nội dung thực tế đã gửi** (sau render) để đối soát | ✅ |
| F-DS-14 | Telegram **tài khoản người dùng** (MTProto) | ⏳ Giai đoạn 2 |
| F-DS-15 | Zalo **tài khoản cá nhân** | ❌ Không hỗ trợ: Zalo không có API chính thức cho tài khoản cá nhân (dùng API không chính thức vi phạm điều khoản, dễ bị khoá) |

### 3.4. Template

| Mã | Yêu cầu | Trạng thái |
|---|---|---|
| F-TP-01 | CRUD template theo (mã, kênh) – cùng mã `otp` có thể có bản cho telegram, sms, email | ✅ |
| F-TP-02 | Cú pháp Jinja2 (minijinja): biến, `if`, `for`, bộ lọc; bộ lọc riêng `money` (1.500.000), `mask` (******6789) | ✅ |
| F-TP-03 | Định dạng text / html (tự escape chống XSS/injection) / markdown; tiêu đề cho email | ✅ |
| F-TP-04 | **Kiểm tra cú pháp khi lưu**, **xem trước** với dữ liệu mẫu | ✅ |
| F-TP-05 | **Thiếu biến = lỗi** (không gửi “Mã OTP của bạn là ” rỗng) | ✅ |
| F-TP-06 | Đánh số phiên bản, lưu nội dung cũ/mới vào audit log khi sửa | ✅ |
| F-TP-07 | `provider_template_id` cho kênh dùng template phía nhà cung cấp (Zalo ZNS) | ✅ |

### 3.5. Quản trị web

| Mã | Yêu cầu | Trạng thái |
|---|---|---|
| F-AD-01 | Đăng nhập (Argon2id + JWT), phân quyền admin / operator / viewer | ✅ |
| F-AD-02 | Quản lý **tài khoản kênh**: form động theo provider; secret **mã hoá AES-256-GCM**, không bao giờ trả lại giao diện | ✅ |
| F-AD-03 | **Gửi thử** ngay từ màn hình tài khoản | ✅ |
| F-AD-04 | Quản lý **template** (soạn, xem trước, nhân bản) | ✅ |
| F-AD-05 | Quản lý **ứng dụng client** và chính sách, cấp/xoay API key | ✅ |
| F-AD-06 | **Lịch sử gửi**: lọc theo trạng thái, kênh, client, thời gian, người nhận, request_id; xem chi tiết từng lần thử, phản hồi của nhà cung cấp | ✅ |
| F-AD-07 | **Gửi lại** / **huỷ** bản tin | ✅ |
| F-AD-08 | **Gửi thủ công** từ web (có hẹn giờ) | ✅ |
| F-AD-09 | **Dashboard**: tổng, thành công, thất bại, tỉ lệ, hàng đợi, theo giờ/kênh/client | ✅ |
| F-AD-10 | **Nhật ký quản trị** (audit log): ai đổi cấu hình gì, lúc nào, từ IP nào | ✅ |
| F-AD-11 | Danh sách **bản tin bị từ chối** | ✅ |
| F-AD-12 | Quản lý người dùng quản trị | ✅ |

## 4. Yêu cầu phi chức năng

| Mã | Yêu cầu | Giải pháp |
|---|---|---|
| NF-01 Hiệu năng | ≥ 500 tin/giây/instance ở tầng ingest; gửi phụ thuộc giới hạn nhà cung cấp | Rust + Tokio async; batch claim; pool DB; tăng `WORKER_CONCURRENCY` |
| NF-02 Độ tin cậy | Không mất bản tin khi gateway/DB/nhà cung cấp lỗi | Ack sau khi ghi DB; outbox pattern trong PostgreSQL; retry; khôi phục job treo |
| NF-03 Mở rộng ngang | Chạy nhiều instance | `SKIP LOCKED`; `RUN_MODE=api/ingest/worker` để scale từng phần |
| NF-04 Bảo mật | Secret không lộ | AES-256-GCM với `MASTER_KEY` (env/Vault); không log token; API key lưu hash |
| NF-05 Kiểm toán | Truy vết đầy đủ | Bảng `notifications`, `notification_attempts`, `inbound_rejects`, `audit_logs` |
| NF-06 Lưu trữ | Lịch sử ≥ 6 tháng | `RETENTION_DAYS` tự xoá; khuyến nghị partition theo tháng khi > 50 triệu bản ghi |
| NF-07 Quan sát | Log & health | Log JSON (`LOG_FORMAT=json`), `/health`; Prometheus metrics ở giai đoạn 2 |
| NF-08 Triển khai | Đơn giản | 1 binary + PostgreSQL; Docker image; docker-compose mẫu |
| NF-09 Graceful shutdown | Không cắt ngang tin đang gửi | SIGTERM → dừng nhận, chờ worker xong (≤ 30s) |

## 5. Các quyết định thiết kế quan trọng

1. **PostgreSQL vừa là kho lịch sử, vừa là hàng đợi gửi** (outbox): consumer chỉ cần ghi DB
   rồi ack → broker không bị chặn khi nhà cung cấp chậm; retry / hẹn giờ / ưu tiên / huỷ / gửi
   lại đều chỉ là cập nhật một dòng. Đổi lại DB là điểm nghẽn ở tải rất cao (≫ vài nghìn tin/giây)
   – khi đó có thể tách hàng đợi gửi sang Kafka/Redis (giai đoạn 3).
2. **At-least-once**, không phải exactly-once: nếu worker chết *sau khi* nhà cung cấp đã nhận tin
   nhưng *trước khi* ghi kết quả, tin có thể bị gửi lại sau `LOCK_TIMEOUT_SECONDS`. Đây là giới
   hạn chung của mọi hệ thống gửi qua API bên thứ ba không hỗ trợ idempotency key.
3. **Render template tại thời điểm gửi lần đầu**, sau đó lưu nội dung đã render → các lần retry
   gửi đúng nội dung cũ, lịch sử phản ánh chính xác những gì đã ra ngoài.
4. **Template bắt buộc (mặc định)** cho client: đây là cơ chế chính chống rò rỉ dữ liệu – client chỉ
   truyền biến, nội dung khung do admin duyệt.
5. **Provider tuỳ biến HTTP API** thay vì code cứng từng nhà mạng SMS Việt Nam – mỗi đơn vị dùng
   một nhà cung cấp khác nhau, API thay đổi thường xuyên.

## 6. Giai đoạn 2 (đã thực hiện)

Các chức năng dưới đây trước là "ngoài phạm vi giai đoạn 1", nay đã được code. Chi tiết cách dùng,
cấu hình và mức độ kiểm chứng: [05-giai-doan-2.md](05-giai-doan-2.md).

| Chức năng | Trạng thái |
|---|---|
| Telegram user account (MTProto, đăng nhập bằng số điện thoại + mã, mật khẩu 2 lớp) | Đã code, chưa thử với Telegram thật |
| Tệp đính kèm (email, Telegram bot/user, SMS HTTP API) | Đã code. Zalo ảnh chưa hỗ trợ |
| Callback kết quả: webhook có chữ ký HMAC, topic/queue `notify.results` | Đã kiểm thử |
| Delivery report từ nhà cung cấp (Viber, Zalo, Twilio, SMS HTTP API) | Đã kiểm thử với HTTP API và Viber (giả lập) |
| Failover tài khoản và fallback kênh (ZNS lỗi → SMS) | Đã kiểm thử |
| Prometheus metrics, OpenTelemetry tracing, cảnh báo khi lỗi cao / tồn đọng | Đã kiểm thử (OTel chưa nối collector thật) |
| SSO (LDAP/AD, OIDC), 2FA TOTP cho admin | 2FA đã kiểm thử; LDAP/OIDC chưa thử với máy chủ thật |
| Danh sách chặn / opt-out, khung giờ cấm gửi (quiet hours) | Đã kiểm thử |
| Duyệt template 2 bước (maker–checker) | Đã kiểm thử |
| Partition `notifications` theo tháng, xuất báo cáo Excel | Đã kiểm thử |

Còn để ngỏ cho các giai đoạn sau: giới hạn tốc độ dùng chung giữa nhiều instance (hiện tính theo
từng process), gửi ảnh qua Zalo, tài khoản Zalo cá nhân (không có API chính thức).
