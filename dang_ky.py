"""
Chương trình 1: Đăng ký môn học (Publisher)
- Gửi thông báo sự kiện sinh viên đăng ký môn lên RabbitMQ (fanout exchange).
- Hỗ trợ gửi lại thông báo cũ (giữ nguyên mã thông báo) để kiểm tra trùng lặp.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid

import pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
EXCHANGE_NAME = "dang_ky_mon"

MON_HOC_MAU = [
    ("INT101", 3),
    ("INT102", 4),
    ("INT103", 3),
    ("INT104", 2),
    ("INT105", 3),
]


def configure_utf8_console() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8")
            except Exception:
                pass


def tao_thong_bao(
    ma_sv: str,
    ma_mon: str,
    so_tin_chi: int,
    ma_thong_bao: str | None = None,
) -> dict:
    """Tạo nội dung thông báo theo yêu cầu: mã SV, mã môn, số tín chỉ, mã thông báo."""
    ma_sv_sach = ma_sv.strip()
    ma_mon_sach = ma_mon.strip()
    if not ma_sv_sach:
        raise ValueError("Mã sinh viên không được để trống.")
    if not ma_mon_sach:
        raise ValueError("Mã môn không được để trống.")
    if int(so_tin_chi) <= 0:
        raise ValueError("Số tín chỉ phải là số nguyên dương.")

    return {
        "ma_thong_bao": (ma_thong_bao or f"TB-{uuid.uuid4().hex[:8].upper()}").strip(),
        "ma_sv": ma_sv_sach,
        "ma_mon": ma_mon_sach,
        "so_tin_chi": int(so_tin_chi),
    }


def gui_nhieu_thong_bao(
    danh_sach_thong_bao: list[dict],
    rabbitmq_url: str = RABBITMQ_URL,
) -> None:
    """Kết nối RabbitMQ và publish một hoặc nhiều thông báo bền vững vào fanout exchange."""
    params = pika.URLParameters(rabbitmq_url)
    connection = pika.BlockingConnection(params)
    try:
        channel = connection.channel()
        channel.exchange_declare(
            exchange=EXCHANGE_NAME,
            exchange_type="fanout",
            durable=True,
        )

        for thong_bao in danh_sach_thong_bao:
            body = json.dumps(thong_bao, ensure_ascii=False).encode("utf-8")
            channel.basic_publish(
                exchange=EXCHANGE_NAME,
                routing_key="",
                body=body,
                properties=pika.BasicProperties(
                    delivery_mode=2,  # 2 = Persistent (lưu xuống đĩa khi queue durable)
                    content_type="application/json",
                    message_id=thong_bao["ma_thong_bao"],
                ),
            )
            print(
                f"[ĐĂNG KÝ] Đã gửi thông báo: "
                f"Mã TB={thong_bao['ma_thong_bao']} | "
                f"SV={thong_bao['ma_sv']} | "
                f"Môn={thong_bao['ma_mon']} | "
                f"Tín chỉ={thong_bao['so_tin_chi']}"
            )
    finally:
        if connection.is_open:
            connection.close()


def gui_thong_bao(thong_bao: dict, rabbitmq_url: str = RABBITMQ_URL) -> None:
    gui_nhieu_thong_bao([thong_bao], rabbitmq_url=rabbitmq_url)


def nhap_so_tin_chi() -> int:
    while True:
        gia_tri = input("  Số tín chỉ: ").strip()
        try:
            so_tc = int(gia_tri)
            if so_tc > 0:
                return so_tc
            print("  -> Số tín chỉ phải lớn hơn 0.")
        except ValueError:
            print("  -> Vui lòng nhập một số nguyên hợp lệ.")


def in_lich_su(lich_su: list[dict]) -> None:
    if not lich_su:
        print("Chưa có thông báo nào được gửi trong phiên này.")
        return
    print("\n--- Lịch sử thông báo đã gửi ---")
    for idx, tb in enumerate(lich_su, start=1):
        print(
            f"  {idx}. [{tb['ma_thong_bao']}] "
            f"SV: {tb['ma_sv']} | Môn: {tb['ma_mon']} | {tb['so_tin_chi']} tín chỉ"
        )


def chay_menu_tuong_tac(rabbitmq_url: str) -> None:
    lich_su: list[dict] = []
    print("=" * 60)
    print("CHƯƠNG TRÌNH ĐĂNG KÝ MÔN HỌC (Publisher - RabbitMQ)")
    print(f"Broker  : {rabbitmq_url}")
    print(f"Exchange: {EXCHANGE_NAME} (fanout, durable)")
    print("=" * 60)

    while True:
        print(
            "\nChọn thao tác:\n"
            "  1. Đăng ký môn học mới\n"
            "  2. Xem danh sách thông báo đã gửi\n"
            "  3. Gửi lại thông báo cũ (giữ nguyên mã thông báo)\n"
            "  4. Gửi nhanh 5 môn mẫu cho 1 sinh viên\n"
            "  0. Thoát"
        )
        chon = input("Nhập lựa chọn: ").strip()

        try:
            if chon == "1":
                ma_sv = input("  Mã sinh viên (vd SV001): ").strip()
                ma_mon = input("  Mã môn (vd INT101): ").strip()
                so_tc = nhap_so_tin_chi()
                tb = tao_thong_bao(ma_sv, ma_mon, so_tc)
                gui_thong_bao(tb, rabbitmq_url=rabbitmq_url)
                lich_su.append(tb)

            elif chon == "2":
                in_lich_su(lich_su)

            elif chon == "3":
                if lich_su:
                    in_lich_su(lich_su)
                    lua_chon = input(
                        "Chọn STT cần gửi lại (Enter = gửi lại tin gần nhất, 0 = nhập thủ công): "
                    ).strip()
                    if lua_chon == "":
                        tb_cu = lich_su[-1]
                    elif lua_chon == "0":
                        ma_tb = input("  Mã thông báo cũ: ").strip()
                        if not ma_tb:
                            raise ValueError("Mã thông báo cũ không được để trống.")
                        ma_sv = input("  Mã sinh viên: ").strip()
                        ma_mon = input("  Mã môn: ").strip()
                        so_tc = nhap_so_tin_chi()
                        tb_cu = tao_thong_bao(ma_sv, ma_mon, so_tc, ma_thong_bao=ma_tb)
                    else:
                        idx = int(lua_chon) - 1
                        if not (0 <= idx < len(lich_su)):
                            print("STT không hợp lệ.")
                            continue
                        tb_cu = lich_su[idx]
                else:
                    print("Chưa có lịch sử trong phiên này. Nhập thông tin thông báo cũ để gửi lại:")
                    ma_tb = input("  Mã thông báo cũ: ").strip()
                    if not ma_tb:
                        raise ValueError("Mã thông báo cũ không được để trống.")
                    ma_sv = input("  Mã sinh viên: ").strip()
                    ma_mon = input("  Mã môn: ").strip()
                    so_tc = nhap_so_tin_chi()
                    tb_cu = tao_thong_bao(ma_sv, ma_mon, so_tc, ma_thong_bao=ma_tb)

                print(f"[ĐĂNG KÝ] Đang gửi lại thông báo cũ [{tb_cu['ma_thong_bao']}]...")
                gui_thong_bao(tb_cu, rabbitmq_url=rabbitmq_url)

            elif chon == "4":
                ma_sv = input("  Mã sinh viên (Enter = SV001): ").strip() or "SV001"
                ds_tb = [tao_thong_bao(ma_sv, ma_mon, tc) for ma_mon, tc in MON_HOC_MAU]
                gui_nhieu_thong_bao(ds_tb, rabbitmq_url=rabbitmq_url)
                lich_su.extend(ds_tb)

            elif chon == "0":
                print("Đã thoát chương trình Đăng ký.")
                break

            else:
                print("Lựa chọn không hợp lệ, vui lòng chọn 0-4.")

        except ValueError as err:
            print(f"[LỖI DỮ LIỆU] {err}")
        except pika.exceptions.AMQPConnectionError:
            print(
                "[LỖI KẾT NỐI] Không thể kết nối RabbitMQ.\n"
                "Hãy đảm bảo RabbitMQ đang chạy, ví dụ:\n"
                "  docker run -d --name rabbit -p 5672:5672 -p 15672:15672 rabbitmq:4-management"
            )
        except KeyboardInterrupt:
            print("\nĐã thoát chương trình Đăng ký.")
            break


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chương trình Đăng ký môn học (Publisher) gửi thông báo qua RabbitMQ."
    )
    parser.add_argument("--url", default=RABBITMQ_URL, help="AMQP URL tới RabbitMQ")
    parser.add_argument("--sv", help="Mã sinh viên (chế độ gửi nhanh 1 lần)")
    parser.add_argument("--mon", help="Mã môn học (chế độ gửi nhanh 1 lần)")
    parser.add_argument("--tc", type=int, help="Số tín chỉ (chế độ gửi nhanh 1 lần)")
    parser.add_argument("--id", dest="ma_thong_bao", help="Mã thông báo tùy chọn (dùng khi gửi lại tin cũ)")
    return parser.parse_args()


def main() -> None:
    configure_utf8_console()
    args = parse_args()

    if args.sv or args.mon or args.tc is not None:
        if not (args.sv and args.mon and args.tc is not None):
            print("Lỗi: Khi gửi nhanh bằng tham số, cần truyền đủ --sv, --mon và --tc.")
            sys.exit(1)
        try:
            tb = tao_thong_bao(args.sv, args.mon, args.tc, ma_thong_bao=args.ma_thong_bao)
            gui_thong_bao(tb, rabbitmq_url=args.url)
        except ValueError as err:
            print(f"[LỖI DỮ LIỆU] {err}")
            sys.exit(1)
        except pika.exceptions.AMQPConnectionError:
            print("[LỖI KẾT NỐI] Không thể kết nối RabbitMQ.")
            sys.exit(1)
        return

    chay_menu_tuong_tac(args.url)


if __name__ == "__main__":
    main()
