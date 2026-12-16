# Bài tập Publisher–Subscriber: Thông báo đăng ký môn học (Python + RabbitMQ)

Dự án cài đặt bài tập với **4 chương trình nhỏ** sử dụng **Python** và **RabbitMQ** (`pika`).

> **Báo cáo trả lời 5 câu hỏi (kèm ảnh chụp màn hình bằng chứng)**: xem tại file **[TraLoi.pdf](./TraLoi.pdf)**.

## 1. Cấu trúc 4 chương trình

| STT | File | Vai trò | Chức năng chính |
| --- | --- | --- | --- |
| 1 | `dang_ky.py` | **Publisher** (Đăng ký) | Gửi thông báo đăng ký môn lên fanout exchange `dang_ky_mon`; hỗ trợ xem lịch sử, gửi lại thông báo cũ (giữ nguyên mã thông báo) và gửi nhanh 5 môn mẫu. |
| 2 | `gui_email.py` | **Subscriber** (Email) | Nhận thông báo từ queue `q_email` và in `"Đã gửi email cho SV..."`. |
| 3 | `hoc_phi.py` | **Subscriber** (Học phí) | Nhận thông báo từ queue `q_hoc_phi`, cộng `số tín chỉ × đơn giá` (mặc định `500,000 VNĐ/TC`), in tổng tiền của sinh viên. |
| 4 | `thoi_khoa_bieu.py` | **Subscriber** (Thời khóa biểu) | Nhận thông báo từ queue `q_thoi_khoa_bieu`, thêm môn và in danh sách môn của sinh viên. |


### Định dạng JSON của mỗi thông báo

```json
{
  "ma_thong_bao": "TB-A1B2C3D4",
  "ma_sv": "SV001",
  "ma_mon": "INT101",
  "so_tin_chi": 3
}
```

### Cơ chế tin cậy được cấu hình sẵn

- **Fanout exchange bền vững**: `dang_ky_mon` (`exchange_type="fanout"`, `durable=True`).
- **Queue riêng bền vững cho từng subscriber**: `q_email`, `q_hoc_phi`, `q_thoi_khoa_bieu` (`durable=True`).
- **Message bền vững**: `delivery_mode=2` (persistent).
- **Manual ack**: `auto_ack=False`, chỉ gọi `basic_ack` sau khi xử lý xong.
- **Idempotent (chống xử lý trùng)**: kiểm tra theo `ma_thong_bao` (có cờ `--no-dedup` để tắt khi cần demo lỗi cộng 2 lần ở Câu 5).

---

## 2. Cài đặt môi trường

### Bước 1: Chạy RabbitMQ

Khởi chạy RabbitMQ bằng Docker (theo slide):

```bash
docker run -d --name rabbit -p 5672:5672 -p 15672:15672 rabbitmq:4-management
```

- Web UI quản lý RabbitMQ: `http://localhost:15672` (tài khoản: `guest` / mật khẩu: `guest`).
- Nếu dùng RabbitMQ từ xa (ví dụ CloudAMQP hoặc máy khác), đặt biến môi trường `RABBITMQ_URL` hoặc truyền `--url <amqp_url>` cho từng script.

### Bước 2: Cài thư viện Python

```bash
pip install -r requirements.txt
```

---

## 3. Cách chạy 4 chương trình

Mở **4 cửa sổ terminal** riêng biệt tại thư mục dự án:

```bash
# Terminal 1 - Email
python gui_email.py

# Terminal 2 - Học phí (có thể đổi đơn giá bằng --don-gia 600000)
python hoc_phi.py

# Terminal 3 - Thời khóa biểu
python thoi_khoa_bieu.py

# Terminal 4 - Đăng ký (Publisher)
python dang_ky.py
```

`dang_ky.py` cũng hỗ trợ gửi nhanh 1 lần qua dòng lệnh:

```bash
python dang_ky.py --sv SV001 --mon INT101 --tc 3
# Gửi lại đúng mã thông báo cũ:
python dang_ky.py --sv SV001 --mon INT101 --tc 3 --id TB-12345678
```

---

## 4. Trả lời 5 câu hỏi

Phần trả lời ngắn gọn kèm ảnh chụp màn hình minh chứng cho cả 5 câu hỏi của bài tập được trình bày đầy đủ trong file **[TraLoi.pdf](./TraLoi.pdf)**.
