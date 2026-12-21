# 06. Hướng dẫn sử dụng giao diện quản trị

Tài liệu dành cho người vận hành và quản trị Notify Gateway. Ảnh chụp dùng dữ liệu demo:
một ngân hàng giả định có các ứng dụng `core-banking`, `ebanking`, `marketing`.

Mục lục:

1. [Đăng nhập](#1-đăng-nhập)
2. [Tổng quan](#2-tổng-quan)
3. [Lịch sử gửi và chi tiết bản tin](#3-lịch-sử-gửi-và-chi-tiết-bản-tin)
4. [Gửi thủ công](#4-gửi-thủ-công)
5. [Tài khoản kênh](#5-tài-khoản-kênh)
6. [Template](#6-template)
7. [Ứng dụng client](#7-ứng-dụng-client)
8. [Danh sách chặn](#8-danh-sách-chặn)
9. [Báo cáo Excel](#9-báo-cáo-excel)
10. [Bản tin bị từ chối](#10-bản-tin-bị-từ-chối)
11. [Cài đặt](#11-cài-đặt)
12. [Nhật ký quản trị, người dùng, 2FA](#12-nhật-ký-quản-trị-người-dùng-2fa)
13. [Quy trình mẫu: đưa một hệ thống mới vào gửi tin](#13-quy-trình-mẫu-đưa-một-hệ-thống-mới-vào-gửi-tin)

**Vai trò:**

| Vai trò | Được làm |
|---|---|
| `viewer` | Xem tổng quan, lịch sử, cấu hình (không thấy secret) |
| `operator` | Như viewer, cộng gửi thủ công, gửi thử tài khoản, gửi lại, huỷ tin, sửa danh sách chặn |
| `admin` | Toàn quyền: tài khoản kênh, template, ứng dụng, cài đặt, người dùng, nhật ký |

---

## 1. Đăng nhập

Mở `http://<máy-gateway>:8080`. Đăng nhập bằng tài khoản cục bộ, tài khoản domain (nếu cấu hình LDAP),
hoặc nút **Đăng nhập SSO** (nếu cấu hình OIDC). Nếu đã bật 2FA, form sẽ hỏi thêm mã 6 số.

![Đăng nhập](images/01-dang-nhap.png)

Lần chạy đầu tiên, user admin được tạo từ `ADMIN_USERNAME` / `ADMIN_PASSWORD` trong `.env`.
Hãy đổi mật khẩu và bật 2FA ngay (mục 12).

## 2. Tổng quan

Số liệu theo khoảng thời gian chọn ở góc phải (1 giờ đến 30 ngày gần nhất):

- tổng yêu cầu, thành công, thất bại, đang chờ gửi lại, hàng đợi đến hạn, đã lên lịch, bị từ chối;
- tỷ lệ thành công; biểu đồ theo giờ;
- bảng theo kênh và theo ứng dụng client.

![Tổng quan](images/02-tong-quan.png)

Cần chú ý khi: **Hàng đợi (đến hạn)** tăng liên tục (worker không kịp gửi hoặc nhà cung cấp chậm),
hoặc **Thất bại** tăng đột biến ở một kênh.

## 3. Lịch sử gửi và chi tiết bản tin

Lọc theo người nhận / `request_id` / id, trạng thái, kênh, client, khoảng ngày. Nút **⬇ Excel**
xuất đúng danh sách đang lọc (tối đa 200.000 dòng).

![Lịch sử gửi](images/03-lich-su.png)

Ý nghĩa các nhãn:

| Nhãn | Ý nghĩa |
|---|---|
| Chờ gửi | Đang trong hàng đợi, hoặc bị giữ do giờ yên lặng (cột lỗi ghi `quiet hours`) |
| Đang gửi / Chờ gửi lại | Đang gọi nhà cung cấp / lỗi tạm thời, sẽ tự thử lại |
| Thành công | Nhà cung cấp đã nhận tin |
| Thất bại | Hết lượt thử hoặc lỗi vĩnh viễn (sai người nhận, sai cấu hình...) |
| Bị chặn | Người nhận nằm trong danh sách chặn, không gửi |
| Đã huỷ | Admin/operator đã huỷ |
| Đã nhận / Đã xem / Không giao được | Báo cáo giao tin (DLR) từ nhà cung cấp |
| ↳ fallback | Tin được tạo tự động để gửi thay qua kênh dự phòng |

Bấm vào một dòng để xem chi tiết. Ví dụ dưới: tin Telegram thất bại (`chat not found`), gateway tự
chuyển sang SMS theo **chuỗi fallback** và tin SMS đã thành công:

![Chi tiết bản tin có fallback](images/04-chi-tiet-ban-tin.png)

Một tin SMS có báo cáo giao tin: thấy nội dung đã gửi, dữ liệu, metadata, từng lần gọi nhà cung cấp
(thời gian, phản hồi) và bản gốc DLR mà nhà mạng gửi về:

![Chi tiết bản tin có DLR](images/05-chi-tiet-dlr.png)

- **Gửi lại** (tin thất bại, đã huỷ, chờ gửi lại): đưa tin vào hàng đợi gửi ngay, sau khi đã sửa nguyên nhân (ví dụ cấu hình tài khoản).
- **Huỷ** (tin đang chờ hoặc chờ gửi lại): không gửi tin này nữa.

## 4. Gửi thủ công

Dùng để gửi tin khẩn hoặc kiểm tra. Chọn kênh, tài khoản (để trống = tài khoản mặc định của kênh),
người nhận (mỗi dòng một người), template hoặc nội dung tự do.

![Gửi thủ công](images/06-gui-thu-cong.png)

- **Hẹn giờ gửi**: tin được giữ đến đúng thời điểm.
- **Ưu tiên**: 1 là cao nhất; tin ưu tiên cao được lấy ra gửi trước.
- **Loại tin**: `Marketing` sẽ bị giữ lại nếu rơi vào giờ yên lặng.
- **Tệp đính kèm**: chỉ email, Telegram, SMS HTTP API.
- **Fallback**: JSON danh sách kênh dự phòng, ví dụ `[{"channel":"sms","template":"otp"}]`.

Tin gửi thủ công được ghi lịch sử với nguồn `admin:<tên user>`.

## 5. Tài khoản kênh

Mỗi tài khoản là một "đường ra" tới nhà cung cấp: bot Telegram, OA Zalo, SMTP, SMS brandname...
Mỗi kênh nên có một tài khoản **mặc định**.

![Tài khoản kênh](images/07-tai-khoan-kenh.png)

Các nút trên mỗi dòng:

| Nút | Tác dụng |
|---|---|
| Gửi thử | Gửi một tin thử tới người nhận bạn nhập, báo kết quả ngay (không vào hàng đợi) |
| Webhook DLR | Lấy URL để khai báo với nhà cung cấp cho báo cáo giao tin |
| Đăng nhập TG | Chỉ với tài khoản Telegram người dùng (MTProto) |
| Sửa / Xoá | Chỉ admin |

**Thêm tài khoản:** chọn kênh và provider, form sẽ hiện đúng các trường cần nhập kèm hướng dẫn.

![Thêm tài khoản](images/08-them-tai-khoan.png)

Ví dụ tài khoản SMS brandname dùng provider **HTTP API (tuỳ biến)**: khai báo URL, body JSON (dùng
biến `to`, `text`...), cách nhận biết thành công (`success_path` = `/code`, `success_value` = `100`),
cách đọc báo cáo giao tin, và **tài khoản dự phòng** `sms-vnpt`:

![Sửa tài khoản SMS](images/09-sua-tai-khoan-sms.png)

- Phần **Thông tin bí mật** (token, mật khẩu, API key) được mã hoá trong DB và không bao giờ hiển thị
  lại. Để trống khi sửa = giữ nguyên giá trị cũ.
- **Tài khoản dự phòng**: khi tài khoản này lỗi, lần thử lại sẽ chuyển sang tài khoản dự phòng.
- **Giới hạn tin/giây**: theo hợp đồng với nhà cung cấp (Telegram ~25–30 tin/giây/bot).

**Webhook DLR:** sao chép URL và khai báo ở trang quản trị của nhà cung cấp. Với Viber có nút
"Đăng ký với Viber" để gateway tự đăng ký. Chỉ đường `/webhooks/` cần mở từ Internet vào.

![Webhook DLR](images/10-webhook-dlr.png)

**Đăng nhập Telegram người dùng:** bấm **Gửi mã đăng nhập**, Telegram gửi mã vào app của tài khoản
đó; nhập mã (và mật khẩu 2 lớp nếu có). Trạng thái sẽ chuyển thành "Đã đăng nhập".

![Đăng nhập Telegram user](images/11-dang-nhap-telegram-user.png)

## 6. Template

Template dùng cú pháp Jinja2 (`{{ ten_bien }}`, `{% if %}`, bộ lọc `money`, `mask`...). Ứng dụng chỉ
gửi `template` + `data`, nội dung do quản trị kiểm soát.

![Danh sách template](images/12-template.png)

- Cột **Loại**: `Giao dịch` hoặc `Marketing` (dùng cho giờ yên lặng).
- Cột **Duyệt**: khi bật duyệt 2 bước, template mới hoặc có thay đổi sẽ ở trạng thái chờ duyệt.
- **Nhân bản**: tạo bản sao để làm template tương tự cho kênh khác.

Khi sửa, nhập **Dữ liệu mẫu** và bấm **Xem trước** để kiểm tra kết quả trước khi lưu. Thiếu biến
sẽ báo lỗi ngay (gateway không bao giờ gửi tin thiếu nội dung, ví dụ OTP rỗng).

![Sửa template](images/13-sua-template.png)

Với Zalo ZNS, nhập **Provider template id** (template đã được Zalo duyệt); `data` sẽ được gửi làm
tham số của template ZNS.

## 7. Ứng dụng client

Mỗi hệ thống nội bộ muốn gửi tin là một **ứng dụng client**, có API key riêng.

![Ứng dụng client](images/14-ung-dung-client.png)

Khi tạo mới hoặc bấm **Đổi key**, API key chỉ hiện **một lần**: sao chép và giao cho đội phát triển
ứng dụng đó. Gateway chỉ lưu mã băm, không xem lại được.

![Sửa ứng dụng client](images/15-sua-ung-dung.png)

| Trường | Ý nghĩa |
|---|---|
| Kênh / tài khoản / template được phép | Giới hạn ứng dụng chỉ dùng đúng những gì cần. Để trống = tất cả |
| IP/CIDR được phép | Chỉ nhận API từ các IP này |
| Giới hạn tin/phút, số người nhận tối đa | Chống gửi tràn do lỗi hoặc bị lợi dụng |
| Cho phép gửi nội dung tự do | Tắt = bắt buộc dùng template (khuyến nghị cho hệ thống ngoài) |
| Cho phép gửi tệp đính kèm, dung lượng tối đa | Mặc định tắt |
| Callback kết quả | URL nội bộ nhận kết quả (ký HMAC-SHA256), chọn các sự kiện cần nhận |

Cách kiểm tra chữ ký callback: xem [05-giai-doan-2.md mục 3](05-giai-doan-2.md#3-callback-kết-quả).

## 8. Danh sách chặn

Người nhận trong danh sách này sẽ không nhận được tin (bản tin vẫn được ghi với trạng thái
**Bị chặn**). Áp dụng cho một kênh hoặc mọi kênh, có thể đặt ngày hết hạn.

![Danh sách chặn](images/16-danh-sach-chan.png)

Bấm **+ Thêm** và dán nhiều người nhận, mỗi dòng một người. Số điện thoại được chuẩn hoá
(`0912...` và `+84912...` là một), nên tìm kiếm bằng đầu số nào cũng ra.

![Thêm vào danh sách chặn](images/17-them-danh-sach-chan.png)

Ứng dụng cũng có thể tự thêm khi khách huỷ đăng ký (`POST /api/v1/suppressions`). Cột **Người thêm**
cho biết ai (admin hoặc ứng dụng nào) đã thêm.

## 9. Báo cáo Excel

Chọn khoảng ngày và tải **báo cáo tổng hợp**: theo ngày và kênh, theo ứng dụng, theo tài khoản,
các lỗi thường gặp. Báo cáo chi tiết từng tin: xuất từ trang Lịch sử gửi (nút ⬇ Excel).

![Báo cáo Excel](images/18-bao-cao-excel.png)

## 10. Bản tin bị từ chối

Các yêu cầu không hợp lệ: JSON sai, API key sai, client không được phép dùng kênh/template,
vượt giới hạn... Kèm nguồn (API/Kafka/RabbitMQ), IP, lý do và nội dung gốc (đã cắt ngắn).
Dùng trang này khi đội ứng dụng báo "gửi mà không thấy tin".

![Bản tin bị từ chối](images/19-ban-tin-bi-tu-choi.png)

## 11. Cài đặt

Chỉ admin. Gồm ba phần:

- **Giờ yên lặng**: khung giờ (theo múi giờ, 420 = UTC+7), kênh và loại tin áp dụng. Tin bị giữ
  lại sẽ tự gửi khi hết khung giờ.
- **Duyệt template (maker–checker)**: bật thì mọi thay đổi template phải được một admin khác duyệt.
- **Cảnh báo vận hành**: gateway tự gửi cảnh báo (ví dụ vào nhóm Telegram vận hành) khi tỷ lệ lỗi
  cao, tin tồn đọng, callback tồn, token Zalo sắp hết hạn.

![Cài đặt](images/20-cai-dat.png)

## 12. Nhật ký quản trị, người dùng, 2FA

**Nhật ký quản trị** ghi mọi thay đổi cấu hình: ai, lúc nào, từ IP nào, thay đổi gì (secret không
bao giờ được ghi).

![Nhật ký quản trị](images/21-nhat-ky.png)

**Người dùng**: tạo user cục bộ, gán vai trò, khoá user, đặt lại 2FA cho người mất điện thoại.
User đăng nhập qua LDAP/OIDC được tạo tự động, vai trò lấy theo nhóm.

![Người dùng](images/22-nguoi-dung.png)

**Bật 2FA**: bấm **2FA** ở góc dưới menu, quét mã QR bằng Google Authenticator / Microsoft
Authenticator, nhập mã 6 số để xác nhận.

![Bật 2FA](images/23-bat-2fa.png)

**Duyệt template**: khi bật maker–checker, admin thứ hai đăng nhập, vào **Template**, bấm **Duyệt**
ở template có thay đổi để xem so sánh bản đang dùng và bản đề xuất, rồi **Duyệt** hoặc **Từ chối**.
Trong lúc chờ, bản cũ vẫn được dùng để gửi.

![Duyệt template](images/24-duyet-template.png)

## 13. Quy trình mẫu: đưa một hệ thống mới vào gửi tin

1. **Tài khoản kênh**: kiểm tra đã có tài khoản cho kênh cần dùng; bấm **Gửi thử** tới số/chat của bạn.
2. **Template**: tạo template (đặt đúng Loại), xem trước với dữ liệu mẫu. Nếu bật duyệt 2 bước, nhờ
   admin khác duyệt.
3. **Ứng dụng client**: tạo ứng dụng, chỉ cho phép đúng kênh/template cần dùng, khai báo IP máy chủ
   của hệ thống, giới hạn tin/phút. Sao chép API key gửi cho đội phát triển.
4. (Tuỳ chọn) Khai báo **Callback kết quả** nếu hệ thống cần biết tin đã gửi/giao.
5. Đội phát triển gửi thử theo [03-dac-ta-api.md](03-dac-ta-api.md) (REST, Kafka hoặc RabbitMQ).
6. Kiểm tra ở **Lịch sử gửi**; nếu không thấy tin, xem **Bản tin bị từ chối**.
7. Trên firewall: chặn máy chủ của hệ thống đó đi ra Internet; chỉ cho kết nối tới gateway.
