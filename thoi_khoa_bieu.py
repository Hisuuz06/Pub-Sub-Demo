"""
Chương trình 4: Thời khóa biểu (Subscriber)
- Nhận thông báo đăng ký môn học từ RabbitMQ.
- Thêm môn vào thời khóa biểu của sinh viên và in danh sách môn hiện có.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

import pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
EXCHANGE_NAME = "dang_ky_mon"
DEFAULT_QUEUE = "q_thoi_khoa_bieu"


def configure_utf8_console() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8")
            except Exception:
                pass


def format_danh_sach_mon(danh_sach: list[dict]) -> str:
    if not danh_sach:
        return "(trống)"
    return ", ".join(f"{mon['ma_mon']} ({mon['so_tin_chi']} TC)" for mon in danh_sach)


def xu_ly_thong_bao(
    thong_bao: dict,
    tkb_sv: dict[str, list[dict]],
    da_xu_ly: set[str],
    dedup: bool = True,
) -> str:
    """Thêm môn vào thời khóa biểu của sinh viên và trả về chuỗi kết quả cần in."""
    ma_tb = str(thong_bao["ma_thong_bao"])
    ma_sv = str(thong_bao["ma_sv"])
    ma_mon = str(thong_bao["ma_mon"])
    so_tc = int(thong_bao["so_tin_chi"])

    ds_mon = tkb_sv.setdefault(ma_sv, [])

    if dedup and ma_tb in da_xu_ly:
        return (
            f"[THỜI KHÓA BIỂU] Bỏ qua thông báo trùng mã {ma_tb} "
            f"(SV {ma_sv}, môn {ma_mon})\n"
            f"  -> Danh sách môn của SV {ma_sv} ({len(ds_mon)} môn): {format_danh_sach_mon(ds_mon)}"
        )

    da_xu_ly.add(ma_tb)
    ds_mon.append({"ma_mon": ma_mon, "so_tin_chi": so_tc})

    return (
        f"[THỜI KHÓA BIỂU] Đã thêm môn {ma_mon} ({so_tc} TC) cho SV {ma_sv} [Mã TB: {ma_tb}]\n"
        f"  -> Danh sách môn của SV {ma_sv} ({len(ds_mon)} môn): {format_danh_sach_mon(ds_mon)}"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chương trình Thời khóa biểu (Subscriber) cập nhật và in danh sách môn."
    )
    parser.add_argument("--url", default=RABBITMQ_URL, help="AMQP URL tới RabbitMQ")
    parser.add_argument(
        "--queue",
        default=DEFAULT_QUEUE,
        help=f"Tên queue sử dụng (mặc định: {DEFAULT_QUEUE}). Có thể đổi để test đọc chung 1 hàng đợi.",
    )
    parser.add_argument(
        "--temp",
        action="store_true",
        help="Dùng queue tạm (exclusive, tự xóa khi tắt) thay vì queue durable cố định.",
    )
    parser.add_argument(
        "--no-dedup",
        action="store_true",
        help="Tắt kiểm tra trùng mã thông báo.",
    )
    return parser.parse_args()


def main() -> None:
    configure_utf8_console()
    args = parse_args()
    dedup = not args.no_dedup
    tkb_sv: dict[str, list[dict]] = {}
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
            ket_qua = xu_ly_thong_bao(thong_bao, tkb_sv, da_xu_ly, dedup=dedup)
            print(ket_qua, flush=True)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, ValueError) as err:
            print(f"[THỜI KHÓA BIỂU] Thông báo không hợp lệ, bỏ qua: {err}", flush=True)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    channel.basic_consume(
        queue=queue_name,
        on_message_callback=callback,
        auto_ack=False,
    )

    print("=" * 60)
    print("CHƯƠNG TRÌNH THỜI KHÓA BIỂU (Subscriber - RabbitMQ)")
    print(f"Exchange : {EXCHANGE_NAME} (fanout)")
    print(f"Queue    : {queue_name} [{che_do_queue}]")
    print(f"Lọc trùng: {'BẬT (idempotent)' if dedup else 'TẮT'}")
    print("Đang chờ thông báo đăng ký môn... (Nhấn Ctrl+C để dừng)")
    print("=" * 60, flush=True)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\n[THỜI KHÓA BIỂU] Đang dừng chương trình...")
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
