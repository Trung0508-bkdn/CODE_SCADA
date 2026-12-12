
import logging
import struct
from pycomm3 import CIPDriver

import ATEQ


# ==================== CAU HINH ====================
ATEQ_IP = "192.168.1.3"  # Thay bang IP ATEQ F6 cua ban


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

log = logging.getLogger("ATEQ_TEST_TIME")


def read_current_program(driver):
    """Doc so chuong trinh hien tai tu Input Assembly."""
    data = ATEQ.read_assembly(driver, ATEQ.INPUT_ASSEMBLY)

    if len(data) < 8:
        raise RuntimeError(
            f"Input Assembly khong du du lieu: {len(data)} bytes"
        )

    program_number = struct.unpack_from("<H", data, 0x06)[0]

    log.info("Chuong trinh hien tai: %d", program_number)
    return program_number


def read_test_time(driver):
    """Doc Test Time cua chuong trinh hien tai, don vi giay."""

    # Su dung ham doc Parameter da co trong ATEQ.py
    test_time = ATEQ.read_current_test_time(driver)

    if test_time is None or test_time < 0:
        raise RuntimeError("Gia tri Test Time khong hop le")

    log.info("Test Time cai dat: %.3f giay", test_time)
    return test_time


def main():
    driver = None
    while True:
        try:
            log.info("Dang ket noi ATEQ tai %s...", ATEQ_IP)

            driver = CIPDriver(ATEQ_IP)

            if not driver.open():
                raise ConnectionError("Khong ket noi duoc ATEQ")

            log.info("Ket noi ATEQ thanh cong")

            # Doc chuong trinh hien tai
            program_number = read_current_program(driver)

            # Doc Test Time cua chuong trinh hien tai
            test_time = read_test_time(driver)

            print("\n========== KET QUA ==========")
            print(f"Chuong trinh hien tai : {program_number+1}")
            print(f"Test Time cai dat     : {test_time:.3f} giay")
            print("=============================\n")
            print(ATEQ.read_realtime(driver))  
        except Exception as e:
            log.exception("Khong doc duoc Test Time: %s", e)

        finally:
            if driver is not None:
                try:
                    driver.close()
                    log.info("Da dong ket noi ATEQ")
                except Exception:
                    pass
        

             
if __name__ == "__main__":
    main()
