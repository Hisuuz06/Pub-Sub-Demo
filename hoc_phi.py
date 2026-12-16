"""
Chương trình 3: Học phí (Subscriber)
- Nhận thông báo đăng ký môn học từ RabbitMQ.
- Cộng (số tín chỉ × đơn giá tự chọn) vào tổng học phí của từng sinh viên và in tổng tiền.
- Mặc định kiểm tra mã thông báo (idempotent) để tránh cộng 2 lần khi nhận trùng.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

import pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
EXCHANGE_NAME = "dang_ky_mon"
DEFAULT_QUEUE = "q_hoc_phi"
DON_GIA_TIN_CHI = 500_000  # VNĐ / tín chỉ (đơn giá tự chọn)


def configure_utf8_console() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8")
            except Exception:
                pass


def xu_ly_thong_bao(
    thong_bao: dict,
    tong_tien_sv: dict[str, int],
    da_xu_ly: set[str],
    don_gia: int = DON_GIA_TIN_CHI,
    dedup: bool = True,
) -> str:
    """Cộng học phí cho sinh viên và trả về chuỗi kết quả cần in."""
    ma_tb = str(thong_bao["ma_thong_bao"])
    ma_sv = str(thong_bao["ma_sv"])
    ma_mon = str(thong_bao["ma_mon"])
    so_tc = int(thong_bao["so_tin_chi"])

    if dedup and ma_tb in da_xu_ly:
        tong_hien_tai = tong_tien_sv.get(ma_sv, 0)
        return (
            f"[HỌC PHÍ] Bỏ qua thông báo trùng mã {ma_tb} "
            f"(SV {ma_sv}, môn {ma_mon}) | "
            f"Tổng tiền SV {ma_sv} giữ nguyên: {tong_hien_tai:,} VNĐ"
        )

    da_xu_ly.add(ma_tb)
    tien_mon = so_tc * don_gia
    tong_tien_sv[ma_sv] = tong_tien_sv.get(ma_sv, 0) + tien_mon

    return (
        f"[HỌC PHÍ] SV {ma_sv} đăng ký môn {ma_mon}: "
        f"+{so_tc} tín chỉ × {don_gia:,} = {tien_mon:,} VNĐ | "
        f"Tổng tiền SV {ma_sv}: {tong_tien_sv[ma_sv]:,} VNĐ [Mã TB: {ma_tb}]"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chương trình Học phí (Subscriber) tính và in tổng tiền học phí."
    )
    parser.add_argument("--url", default=RABBITMQ_URL, help="AMQP URL tới RabbitMQ")
    parser.add_argument(
        "--queue",
        default=DEFAULT_QUEUE,
        help=f"Tên queue sử dụng (mặc định: {DEFAULT_QUEUE}). Có thể đổi để test đọc chung 1 hàng đợi.",
    )
    parser.add_argument(
        "--don-gia",
        type=int,
        default=DON_GIA_TIN_CHI,
        help=f"Đơn giá mỗi tín chỉ theo VNĐ (mặc định: {DON_GIA_TIN_CHI:,}).",
    )
    parser.add_argument(
        "--temp",
        action="store_true",
        help="Dùng queue tạm (exclusive, tự xóa khi tắt) để kiểm chứng mất message ở Câu 3.",
    )
    parser.add_argument(
        "--no-dedup",
        action="store_true",
        help="Tắt kiểm tra trùng mã thông báo để kiểm chứng lỗi cộng 2 lần ở Câu 5.",
    )
    return parser.parse_args()


def main() -> None:
    configure_utf8_console()
    args = parse_args()
    dedup = not args.no_dedup
    tong_tien_sv: dict[str, int] = {}
    da_xu_ly: set[str] = set()

    try:
        connection = pika.BlockingConnection(pika.URLParameters(args.url))
    except pika.exceptions.AMQPConnectionError:
        print(
            "[LỖI KẾT NỐI] Không thể kết nối RabbitMQ.\n"
            "Hãy khởi động RabbitMQ trước, ví dụ:\n"
            "  docker run -d --name rabbit -p 5672:5672 -p 15672:15672 rabbitmq:4-management"
        )
        sys.exit(1)

    channel = connection.channel()
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type="fanout",
        durable=True,
    )

    if args.temp:
        result = channel.queue_declare(queue="", exclusive=True, durable=False)
        queue_name = result.method.queue
        che_do_queue = "TẠM (exclusive, non-durable)"
    else:
        queue_name = args.queue
        channel.queue_declare(queue=queue_name, durable=True)
        che_do_queue = "BỀN VỮNG (durable)"

    channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name)
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body: bytes) -> None:
        try:
            thong_bao = json.loads(body.decode("utf-8"))
            ket_qua = xu_ly_thong_bao(
                thong_bao,
                tong_tien_sv,
                da_xu_ly,
                don_gia=args.don_gia,
                dedup=dedup,
            )
            print(ket_qua, flush=True)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, ValueError) as err:
            print(f"[HỌC PHÍ] Thông báo không hợp lệ, bỏ qua: {err}", flush=True)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    channel.basic_consume(
        queue=queue_name,
        on_message_callback=callback,
        auto_ack=False,
    )

    print("=" * 60)
    print("CHƯƠNG TRÌNH HỌC PHÍ (Subscriber - RabbitMQ)")
    print(f"Exchange : {EXCHANGE_NAME} (fanout)")
    print(f"Queue    : {queue_name} [{che_do_queue}]")
    print(f"Đơn giá  : {args.don_gia:,} VNĐ / tín chỉ")
    print(f"Lọc trùng: {'BẬT (idempotent)' if dedup else 'TẮT (dễ cộng 2 lần)'}")
    print("Đang chờ thông báo đăng ký môn... (Nhấn Ctrl+C để dừng)")
    print("=" * 60, flush=True)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\n[HỌC PHÍ] Đang dừng chương trình...")
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
