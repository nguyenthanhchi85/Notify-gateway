# 04. Kế hoạch triển khai (lịch dự án)

> **Giả định:** bắt đầu thứ Hai **04/01/2027**; nhân sự gồm 1 lập trình viên Rust (toàn thời gian),
> 1 QA/frontend (bán thời gian), 1 DevOps/an ninh mạng (bán thời gian), 1 đầu mối nghiệp vụ.
> Nghỉ Tết Nguyên đán (Đinh Mùi) khoảng **08/02 – 12/02/2027**. Điều chỉnh theo thực tế đơn vị.
>
> Mã nguồn MVP (giai đoạn 1) **đã có trong repo này**, nên phần lớn thời gian là tích hợp thật,
> kiểm thử, vận hành và đưa các ứng dụng vào dùng.

## 1. Đường găng (critical path) – cần làm NGAY tuần đầu

Các thủ tục với nhà cung cấp mất nhiều thời gian hơn phần code:

| Việc | Thời gian ước tính | Ghi chú |
|---|---|---|
| Đăng ký **SMS brandname** với nhà mạng / nhà cung cấp | 1–3 tuần | Cần giấy tờ doanh nghiệp, đăng ký mẫu tin |
| Tạo & xác thực **Zalo Official Account**, đăng ký **ZNS**, gửi duyệt template ZNS | 1–3 tuần | Mỗi template ZNS phải được Zalo duyệt; cần nạp tiền ZNS |
| Tạo **Viber bot** (Viber hiện yêu cầu đăng ký bot thương mại) / hợp đồng Viber Business qua đối tác | 1–4 tuần | |
| Tài khoản **SMTP** dịch vụ (mail server nội bộ / Office 365 / Gmail Workspace), SPF/DKIM/DMARC | 2–5 ngày | Tránh email vào spam |
| Tạo **Telegram bot** (@BotFather) | 1 ngày | |
| Mở firewall cho gateway tới domain nhà cung cấp / dựng forward proxy | 2–5 ngày | Theo quy trình phê duyệt của đơn vị |

## 2. Lịch chi tiết

| Giai đoạn | Thời gian | Công việc | Kết quả bàn giao |
|---|---|---|---|
| **0. Khởi động** | T1: 04/01 – 08/01 | Chốt yêu cầu với các đơn vị (danh sách ứng dụng client, kênh, loại tin, lưu lượng dự kiến, thời gian lưu trữ); nộp hồ sơ brandname / Zalo / Viber; quy hoạch mạng & firewall | Biên bản chốt yêu cầu (tài liệu 01), danh sách client & template ban đầu |
| **1a. Hạ tầng** | T2: 11/01 – 15/01 | PostgreSQL (HA/backup), Kafka topic / RabbitMQ queue + ACL, môi trường DEV/UAT/PROD, CI/CD build Docker, quản lý `MASTER_KEY` & `JWT_SECRET` (Vault / secret của K8s) | Môi trường UAT chạy được bản MVP |
| **1b. Tích hợp kênh** | T2–T3: 11/01 – 22/01 | Kết nối thật Telegram, Email SMTP, SMS (cấu hình HTTP API theo nhà cung cấp), Viber; viết test tích hợp với mock server; chuẩn hoá bộ template đầu tiên | Gửi thật thành công 4 kênh trên UAT |
| **1c. Zalo & hoàn thiện** | T4–T5: 25/01 – 05/02 | Zalo OA/ZNS khi được duyệt (kiểm tra refresh token); test tải (mục tiêu ≥ 500 tin/giây ingest); bổ sung Prometheus metrics + cảnh báo; tài liệu vận hành (runbook) | Báo cáo test tải, dashboard giám sát, runbook |
| *Nghỉ Tết* | 08/02 – 12/02 | | |
| **2. UAT & bảo mật** | T6–T7: 15/02 – 26/02 | 1–2 ứng dụng thí điểm tích hợp (Kafka + REST); UAT với nghiệp vụ; rà soát bảo mật / pentest (API key, phân quyền, XSS, secret); kiểm thử sự cố: tắt DB, tắt broker, nhà cung cấp trả lỗi, kill worker | Biên bản UAT, báo cáo bảo mật, danh sách lỗi đã sửa |
| **3. Go-live** | T8: 01/03 – 05/03 | Triển khai PROD; chuyển dần ứng dụng sang gửi qua gateway; **chặn egress** trực tiếp từ các máy chủ ứng dụng; đào tạo admin/operator | Hệ thống chạy PROD, tài liệu hướng dẫn sử dụng |
| **4. Mở rộng (GĐ 2)** | T9–T14: 08/03 – 16/04 | Ưu tiên theo nhu cầu: callback kết quả (webhook / topic `notify.results`); failover tài khoản/kênh (ZNS → SMS); delivery report; tệp đính kèm; rate limit phân tán; SSO/2FA; Telegram user account (MTProto); partition bảng theo tháng | Các bản phát hành nhỏ mỗi 2 tuần |

## 3. Biểu đồ Gantt

```mermaid
gantt
    title Notify Gateway – kế hoạch triển khai 2027
    dateFormat  YYYY-MM-DD
    axisFormat  %d/%m
    excludes    weekends

    section Thủ tục nhà cung cấp
    SMS brandname                  :crit, p1, 2027-01-04, 15d
    Zalo OA + ZNS + duyệt template :crit, p2, 2027-01-04, 15d
    Viber bot / Business           :p3, 2027-01-04, 20d
    Firewall / proxy egress        :p4, 2027-01-04, 5d

    section Giai đoạn 1
    Chốt yêu cầu                   :a0, 2027-01-04, 5d
    Hạ tầng DEV/UAT, CI/CD         :a1, 2027-01-11, 5d
    Tích hợp Telegram/Email/SMS/Viber :a2, 2027-01-11, 10d
    Zalo OA/ZNS                    :a3, after p2, 5d
    Test tải + giám sát + runbook  :a4, 2027-01-25, 10d

    section Nghỉ Tết
    Tết Nguyên đán                 :done, tet, 2027-02-08, 5d

    section Giai đoạn 2-3
    UAT ứng dụng thí điểm          :u1, 2027-02-15, 10d
    Rà soát bảo mật / pentest      :u2, 2027-02-15, 10d
    Go-live + chặn egress          :milestone, g1, 2027-03-01, 5d

    section Mở rộng
    Callback, failover, DLR, SSO...:e1, 2027-03-08, 30d
```

## 4. Phân công (RACI rút gọn)

| Hạng mục | Lập trình viên | DevOps/ATTT | QA | Nghiệp vụ |
|---|---|---|---|---|
| Chốt yêu cầu, danh sách template | C | C | I | **A/R** |
| Thủ tục brandname / Zalo / Viber | I | C | I | **A/R** |
| Hạ tầng, firewall, secret | C | **A/R** | I | I |
| Tích hợp kênh, sửa lỗi, tính năng GĐ2 | **A/R** | C | C | I |
| Test tải, test sự cố, UAT | R | R | **A/R** | R |
| Go-live, chặn egress | R | **A/R** | C | C |

(R: thực hiện, A: chịu trách nhiệm, C: tham vấn, I: được thông báo)

## 5. Tiêu chí nghiệm thu go-live

- [ ] 100% loại tin của ứng dụng thí điểm gửi qua gateway; không còn máy chủ ứng dụng nào ra Internet trực tiếp để gửi tin.
- [ ] Tỉ lệ gửi thành công ≥ 99% (không tính lỗi do người nhận: sai số, chưa follow OA, chưa /start bot).
- [ ] Độ trễ từ lúc nhận đến lúc gửi (p95) ≤ 5 giây khi tải bình thường.
- [ ] Không mất bản tin khi khởi động lại gateway, DB hoặc broker (đã kiểm thử).
- [ ] Mọi thay đổi cấu hình đều có trong nhật ký quản trị; secret không xuất hiện trong log/DB dạng rõ.
- [ ] Có cảnh báo khi: hàng đợi tồn đọng, tỉ lệ lỗi tăng, token Zalo sắp hết hạn, DB/broker mất kết nối.
- [ ] Sao lưu PostgreSQL hằng ngày, đã thử khôi phục; `MASTER_KEY` được lưu trữ an toàn có bản dự phòng.

## 6. Rủi ro

| Rủi ro | Ảnh hưởng | Giảm thiểu |
|---|---|---|
| Thủ tục nhà cung cấp chậm (brandname, ZNS) | Trễ go-live kênh đó | Làm ngay tuần 1; go-live theo từng kênh, kênh nào xong trước chạy trước |
| Nhà cung cấp SMS đổi API | Gửi lỗi | Dùng provider HTTP API cấu hình được, không phải sửa code |
| Refresh token Zalo hết hạn (không gửi > 3 tháng) | Không gửi được Zalo | Cảnh báo; tác vụ refresh định kỳ (GĐ2); tài liệu cấp lại token |
| Mất `MASTER_KEY` | Không giải mã được secret | Lưu ở secret manager + bản sao offline; quy trình nhập lại secret |
| PostgreSQL quá tải khi lưu lượng rất lớn | Chậm | Tách instance worker, partition, tăng tài nguyên; GĐ3 cân nhắc hàng đợi riêng |
| Ứng dụng client gửi dữ liệu nhạy cảm qua biến template | Rò rỉ | Rà soát template; giới hạn template theo client; filter `mask`; kiểm tra định kỳ lịch sử |
