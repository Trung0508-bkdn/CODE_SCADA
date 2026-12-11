"""Ham giao tiep ATEQ F6 qua EtherNet/IP (pycomm3).

Module nay gom cac ham ket noi, doc realtime, doc parameter,
doc don vi va doc Last Result. Khong can dung class quan ly rieng.

Cach dung co ban:
    from ATEQ import connect_ateq, read_realtime, get_last_result

    ateq = connect_ateq("192.168.1.3")
    if ateq is not None:
        realtime = read_realtime(ateq)
"""

import logging
import struct
import time
from typing import Iterable

from pycomm3 import CIPDriver

log = logging.getLogger(__name__)
log.setLevel(logging.WARNING)

# ==================== CAU HINH ATEQ ====================

CLASS_CODE = 0x04
ATTRIBUTE = 3
INPUT_ASSEMBLY = 101
OUTPUT_ASSEMBLY = 100
OUTPUT_SIZE = 255
PARAMETER_OFFSET = 0x20

CMD_READ_PARAMETERS = 0x0020
CMD_READ_LAST_RESULT = 0x8000
PARAMETER_TEST_TIME = 0x0003

COMMAND_TIMEOUT = 5.0
POLL_INTERVAL = 0.05
RESULT_OFFSET = 0x20
CYCLE_END_BIT = 1 << 5


# ==================== KET NOI ====================

def connect_ateq(ip_address: str):
    """Mo ket noi CIP moi den ATEQ; tra ve CIPDriver hoac None."""
    driver = None
    try:
        log.info("[ATEQ] Dang ket noi den %s...", ip_address)
        driver = CIPDriver(ip_address)

        if driver.open():
            log.info("[ATEQ] Ket noi thanh cong: %s", ip_address)
            return driver

        log.warning("[ATEQ] Khong mo duoc ket noi den %s", ip_address)

    except Exception:
        log.exception("[ATEQ] Loi ket noi den %s", ip_address)

    if driver is not None:
        try:
            driver.close()
        except Exception:
            pass
    return None


# ==================== ASSEMBLY DUNG CHUNG ====================

def read_assembly(driver, instance: int = INPUT_ASSEMBLY) -> bytes:
    """Doc Input Assembly 101 hoac Output Assembly 100."""
    response = driver.generic_message(
        service=0x0E,
        class_code=CLASS_CODE,
        instance=instance,
        attribute=ATTRIBUTE,
        request_data=b"",
        connected=False,
        name=f"read_assembly_{instance}",
    )

    if response is None:
        raise IOError(f"ATEQ khong tra response Assembly {instance}")
    if response.error:
        raise IOError(f"Loi doc Assembly {instance}: {response.error}")
    if response.value is None:
        raise IOError(f"Assembly {instance} tra ve value=None")

    return bytes(response.value)


def write_assembly(driver, output_table: bytes | bytearray) -> None:
    """Ghi Output Assembly 100, dung kich thuoc 255 byte."""
    if len(output_table) != OUTPUT_SIZE:
        raise ValueError(
            f"Output Assembly can {OUTPUT_SIZE} bytes, nhan {len(output_table)} bytes"
        )

    response = driver.generic_message(
        service=0x10,
        class_code=CLASS_CODE,
        instance=OUTPUT_ASSEMBLY,
        attribute=ATTRIBUTE,
        request_data=bytes(output_table),
        data_type=None,
        connected=True,
        name="write_output_assembly",
    )

    if response is None:
        raise IOError("ATEQ khong tra response khi ghi Output Assembly")
    if response.error:
        raise IOError(f"Loi ghi Output Assembly: {response.error}")


def decode(fmt: str, data: bytes, offset: int, scale: float = 1.0):
    """Giai ma du lieu little-endian, co the chia scale."""
    if data is None:
        raise ValueError("Buffer du lieu la None")
    if offset < 0:
        raise ValueError("Offset khong duoc am")

    size = struct.calcsize(fmt)
    if len(data) < offset + size:
        raise ValueError(
            f"Buffer qua ngan: len={len(data)}, can toi thieu {offset + size} bytes"
        )

    value = struct.unpack_from(fmt, data, offset)[0]
    return value / scale if scale != 1.0 else value


def write_word(buffer: bytearray, offset: int, value: int) -> None:
    """Ghi UINT16 little-endian vao buffer."""
    if offset < 0 or offset + 2 > len(buffer):
        raise ValueError(f"Offset {offset} nam ngoai buffer")
    if not 0 <= value <= 0xFFFF:
        raise ValueError(f"Gia tri UINT16 khong hop le: {value}")
    struct.pack_into("<H", buffer, offset, value)


# ==================== REALTIME ====================


def read_realtime(driver) -> dict:
    """Doc trang thai chu trinh, pressure, leak, unit va alarm."""

    data = read_assembly(driver, INPUT_ASSEMBLY)

    if len(data) < 32:
        raise ValueError(
            f"Input Assembly qua ngan: {len(data)} bytes"
        )

    status_word = decode("<H", data, 0x0C)
    step_code = decode("<H", data, 0x0E)

    pressure = decode("<i", data, 0x10, 1000.0)
    pressure_unit = decode("<i", data, 0x14, 1000.0)

    leak = decode("<i", data, 0x18, 1000.0)
    leak_unit = decode("<i", data, 0x1C, 1000.0)

    # Gia dinh Alarm realtime nam o bit 3 cua status_word.
    alarm = bool(status_word & (1 << 3))

    return {
        "step_code": step_code,
        "status_word": status_word,
        "cycle_end": bool(status_word & CYCLE_END_BIT),
        "alarm": alarm,
        "pressure": pressure,
        "pressure_unit_code": pressure_unit,
        "leak": leak,
        "leak_unit_code": leak_unit,
    }



def get_current_program(driver) -> int:
    """Doc Current Program tai offset 0x06 cua Input Assembly."""
    data = read_assembly(driver, INPUT_ASSEMBLY)
    if len(data) < 8:
        raise RuntimeError(
            f"Input Assembly khong du du lieu: {len(data)} bytes"
        )
    return struct.unpack_from("<H", data, 0x06)[0]


# ==================== COMMAND / PARAMETER ====================

def wait_command(
    driver,
    expected_command: int,
    timeout: float = COMMAND_TIMEOUT,
) -> bytes:
    """Cho command echo; error code 0xFFFF nghia la dang xu ly."""
    deadline = time.monotonic() + timeout
    last_header = None

    while time.monotonic() < deadline:
        data = read_assembly(driver, INPUT_ASSEMBLY)
        if len(data) < 4:
            raise IOError(f"Input Assembly qua ngan: {len(data)} bytes")

        echo, error_code = struct.unpack_from("<HH", data, 0)
        last_header = data[:4].hex(" ")

        if echo == expected_command:
            if error_code == 0xFFFF:
                time.sleep(POLL_INTERVAL)
                continue
            if error_code != 0:
                raise RuntimeError(
                    f"ATEQ bao loi command 0x{expected_command:04X}: "
                    f"error=0x{error_code:04X}; header={last_header}"
                )
            return data

        time.sleep(POLL_INTERVAL)

    raise TimeoutError(
        f"Timeout command 0x{expected_command:04X}; header cuoi={last_header}"
    )


def send_command(
    driver,
    output_table: bytearray,
    command: int,
    timeout: float = COMMAND_TIMEOUT,
) -> bytes:
    """Gui command theo canh 0 -> command, cho phan hoi, sau do clear."""
    write_word(output_table, 0x00, 0)
    write_assembly(driver, output_table)
    time.sleep(0.05)

    try:
        write_word(output_table, 0x00, command)
        write_assembly(driver, output_table)
        log.info("[ATEQ] Da gui command 0x%04X", command)
        return wait_command(driver, command, timeout=timeout)
    finally:
        write_word(output_table, 0x00, 0)
        try:
            write_assembly(driver, output_table)
            log.info("[ATEQ] Da clear command 0x%04X", command)
        except Exception:
            log.exception("[ATEQ] Khong clear duoc command 0x%04X", command)


def make_parameter_request(
    output_table: bytearray,
    parameter_ids: Iterable[int],
) -> None:
    """Ghi count va danh sach parameter ID tai Output offset 0x20."""
    ids = list(parameter_ids)
    if not ids:
        raise ValueError("Danh sach parameter_ids khong duoc rong")

    request = struct.pack("<H", len(ids))
    request += b"".join(struct.pack("<H", pid) for pid in ids)
    end = PARAMETER_OFFSET + len(request)
    if end > len(output_table):
        raise ValueError("Output Assembly khong du vung request parameter")

    output_table[PARAMETER_OFFSET:end] = request
    log.info("[ATEQ] Parameter request: %s", request.hex(" "))


def decode_parameters(
    data: bytes,
    parameter_ids: Iterable[int],
) -> dict[int, float]:
    """Giai ma record parameter 6 byte: UINT16 ID + INT32 value / 1000."""
    ids = list(parameter_ids)
    record_size = 6
    needed = PARAMETER_OFFSET + len(ids) * record_size
    if len(data) < needed:
        raise ValueError(
            f"Input Assembly co {len(data)} bytes, can toi thieu {needed} bytes"
        )

    found: dict[int, float] = {}
    for index in range(len(ids)):
        offset = PARAMETER_OFFSET + index * record_size
        parameter_id = struct.unpack_from("<H", data, offset)[0]
        raw_value = struct.unpack_from("<i", data, offset + 2)[0]
        found[parameter_id] = raw_value / 1000.0
        log.info(
            "[ATEQ] Parameter record %d: ID=0x%04X, raw=%d, value=%.3f",
            index + 1,
            parameter_id,
            raw_value,
            found[parameter_id],
        )

    missing = [pid for pid in ids if pid not in found]
    if missing:
        raw_hex = data[PARAMETER_OFFSET:needed].hex(" ")
        raise ValueError(
            f"Khong thay parameter ID {[f'0x{x:04X}' for x in missing]}; "
            f"ID doc duoc={[f'0x{x:04X}' for x in found]}; HEX={raw_hex}"
        )
    return found


def read_current_test_time(driver) -> float:
    """Doc parameter Test Time (ID 0x0003), tra ve giay theo raw / 1000."""
    parameter_ids = [PARAMETER_TEST_TIME]
    output_table = bytearray(read_assembly(driver, OUTPUT_ASSEMBLY))

    if len(output_table) != OUTPUT_SIZE:
        raise ValueError(
            f"Output Assembly co {len(output_table)} bytes; can {OUTPUT_SIZE}"
        )

    make_parameter_request(output_table, parameter_ids)
    write_assembly(driver, output_table)
    time.sleep(0.05)

    response = send_command(driver, output_table, CMD_READ_PARAMETERS)
    log.info("[ATEQ] Parameter command response: %s", response[:4].hex(" "))

    data = read_assembly(driver, INPUT_ASSEMBLY)
    record_length = len(parameter_ids) * 6
    log.info(
        "[ATEQ] Test Time response HEX: %s",
        data[PARAMETER_OFFSET:PARAMETER_OFFSET + record_length].hex(" "),
    )

    values = decode_parameters(data, parameter_ids)
    test_time = values[PARAMETER_TEST_TIME]
    log.info("[ATEQ] Test Time config = %.3f s", test_time)
    return test_time


# ==================== UNIT CODES ====================

UNIT_TABLE = {
    0: "cm3/s",
    1000: "cm3/min",
    2000: "cm3/h",
    3000: "mm3/s",
    4000: "Calibrated Pascal (Pa)",
    5000: "Calibrated Pascal/second (Pa/s)",
    6000: "Pascal (Pa)",
    7000: "High resolution Pascal (Pa HR)",
    8000: "Pascal/second (Pa/s)",
    9000: "High resolution Pascal/second (Pa/s HR)",
    10000: "Second (s)",
    11000: "Bar",
    12000: "Kilopascal (kPa)",
    13000: "PSI",
    14000: "Millibar (mbar)",
    15000: "Megapascal (MPa)",
    16000: "Liter (l)",
    17000: "Calibration check unit",
    18000: "Kilopascal/second (kPa/s)",
    19000: "Millimeter (mm)",
    30000: "Liter/hour (l/h)",
    43000: "D mode Pascal (Pa)",
    44000: "Low resolution Pascal (Pa LR)",
    45000: "Low resolution Pascal/second (Pa/s LR)",
    46000: "Inch3/s",
    47000: "Inch3/min",
    48000: "Inch3/hour",
    49000: "Feet3/hour",
    50000: "Milliliter/second (ml/s)",
    51000: "Milliliter/minute (ml/min)",
    52000: "Milliliter/hour (ml/h)",
    53000: "Liter/minute (l/min)",
    54000: "Meter3/hour (m3/h)",
    55000: "Millimeter3 (mm3)",
    56000: "Centimeter3 (cm3)",
    57000: "Microsecond (us)",
    58000: "USA cm3/s",
    59000: "USA cm3/min",
    60000: "USA cm3/h",
    61000: "Milliliter (ml)",
    62000: "Liter (l)",
    63000: "Inch3",
    64000: "Feet3",
    68000: "oz(US)/s",
    69000: "oz(US)/min",
    70000: "oz(US)/h",
    71000: "oz(UK)/s",
    72000: "oz(UK)/min",
    73000: "oz(UK)/h",
    74000: "US gallon",
    75000: "UK gallon",
    76000: "PPM",
    77000: "PPM HR",
    78000: "Calibrated PPM",
    80000: "mmCE",
    81000: "mmCE/s",
    84000: "SCCM",
    92000: "Points",
    93000: "Feet3/s F620",
    94000: "Feet3/min F620",
    95000: "ACCM MF",
    96000: "Inch Mercury (inHg)",
    99000: "Millimeter Mercury (mmHg)",
    100000: "ug H2O/min",
    102000: "No unit",
}


def _read_unit_field(driver, offset: int) -> tuple[int, str]:
    """Doc unit code tu INT32, ma don vi = raw / 1000."""
    data = read_assembly(driver, INPUT_ASSEMBLY)
    if len(data) < offset + 4:
        raise ValueError(
            f"Input Assembly co {len(data)} bytes; can toi thieu {offset + 4}"
        )

    raw_value = struct.unpack_from("<i", data, offset)[0]
    unit_code = round(raw_value / 1000.0)
    unit_label = UNIT_TABLE.get(unit_code, f"Unknown unit code {unit_code}")
    log.info(
        "[ATEQ] Unit offset=0x%02X, raw=%d, code=%d, name=%s",
        offset,
        raw_value,
        unit_code,
        unit_label,
    )
    return unit_code, unit_label


def read_pressure_unit(driver) -> str:
    """Doc ten pressure unit tu offset 0x14."""
    return _read_unit_field(driver, 0x14)[1]


def read_leak_unit(driver) -> str:
    """Doc ten leak unit tu offset 0x1C."""
    return _read_unit_field(driver, 0x1C)[1]


def read_realtime_units(driver) -> dict[str, int | str]:
    """Doc ca don vi pressure va leak trong mot lan doc Input Assembly."""
    data = read_assembly(driver, INPUT_ASSEMBLY)
    if len(data) < 0x20:
        raise ValueError(
            f"Input Assembly co {len(data)} bytes; can toi thieu 32 bytes"
        )

    pressure_raw = struct.unpack_from("<i", data, 0x14)[0]
    leak_raw = struct.unpack_from("<i", data, 0x1C)[0]
    pressure_code = round(pressure_raw )
    leak_code = round(leak_raw )

    result = {
        "pressure_unit_code": pressure_code,
        "pressure_unit": UNIT_TABLE.get(
            pressure_code, f"Unknown unit code {pressure_code}"
        ),
        "leak_unit_code": leak_code,
        "leak_unit": UNIT_TABLE.get(
            leak_code, f"Unknown unit code {leak_code}"
        ),
    }
    log.info("[ATEQ] Realtime units: %s", result)
    return result


# ==================== LAST RESULT ====================

def get_last_result(driver, timeout: float = COMMAND_TIMEOUT) -> dict:
    """Doc Last Result sau khi ATEQ bao Cycle End.

    Word 3 duoc doc tai RESULT_OFFSET + 0x04; pressure tai +0x08;
    leak tai +0x10. Cac offset va bit duoc giu theo code/tai lieu dang dung.
    """
    # 1. Chi doc Last Result khi chu trinh da ket thuc.
    data = read_assembly(driver, INPUT_ASSEMBLY)
    if len(data) < 0x0E:
        raise ValueError("Input Assembly qua ngan de doc Cycle End")

    status_word = struct.unpack_from("<H", data, 0x0C)[0]
    if not (status_word & CYCLE_END_BIT):
        raise RuntimeError("ATEQ chua bao Cycle End, khong doc Last Result")

    # 2. Lay Output Assembly hien tai va gui lenh Read Last Result.
    output_table = bytearray(read_assembly(driver, OUTPUT_ASSEMBLY))
    if len(output_table) != OUTPUT_SIZE:
        raise ValueError(
            f"Output Assembly co {len(output_table)} bytes, can {OUTPUT_SIZE}"
        )

    send_command(
        driver,
        output_table,
        CMD_READ_LAST_RESULT,
        timeout=timeout,
    )

    # 3. Doc vung Last Result tu Input Assembly.
    data = read_assembly(driver, INPUT_ASSEMBLY)
    required_size = RESULT_OFFSET + 0x14
    if len(data) < required_size:
        raise ValueError(
            f"Input Assembly qua ngan: {len(data)} bytes; can {required_size} bytes"
        )

    # Word 3: bit 0 PASS, bit 1 fail max flow, bit 2 fail min flow, bit 3 alarm.
    result_word3 = struct.unpack_from("<H", data, RESULT_OFFSET + 0x04)[0]
    pass_bit = bool(result_word3 & (1 << 0))
    fail_max_flow = bool(result_word3 & (1 << 1))
    fail_min_flow = bool(result_word3 & (1 << 2))
    alarm = bool(result_word3 & (1 << 3))

    if fail_max_flow or fail_min_flow:
        test_status = "FAIL"
    elif pass_bit:
        test_status = "PASS"
    else:
        test_status = "UNKNOWN"

    pressure = struct.unpack_from(
        "<i", data, RESULT_OFFSET + 0x08
    )[0] / 1000.0
    leak = struct.unpack_from(
        "<i", data, RESULT_OFFSET + 0x10
    )[0] / 1000.0

    log.info(
        "[ATEQ LAST RESULT] Status=%s | Pressure=%.3f | Leak=%.3f | Word3=0x%04X",
        test_status,
        pressure,
        leak,
        result_word3,
    )

    return {
        "status": test_status,
        "pass": pass_bit,
        "fail_max_flow": fail_max_flow,
        "fail_min_flow": fail_min_flow,
        "alarm": alarm,
        "result_word3": result_word3,
        "pressure": pressure,
        "leak": leak,
    }
def read_current_program_test_time(driver) -> dict:
    """
    Doc Test Time setting cua chuong trinh hien tai tren ATEQ.

    Khong chon chuong trinh moi.
    Khong thay doi chuong trinh dang duoc chon.
    """

    # Doc chuong trinh hien tai truoc khi doc tham so.
    program_raw_before = get_current_program(driver)
    program_number = program_raw_before + 1

    log.info(
        "[ATEQ] Current program: P%d (raw=%d)",
        program_number,
        program_raw_before,
    )

    # Doc tham so TEST TIME, ID = 0x0003.
    # Ham nay da co trong ATEQ.py cua ban.
    test_time = read_current_test_time(driver)

    # Kiem tra chuong trinh co thay doi trong luc doc khong.
    program_raw_after = get_current_program(driver)

    if program_raw_before != program_raw_after:
        raise RuntimeError(
            "[ATEQ] Chuong trinh thay doi trong luc doc Test Time: "
            f"truoc=P{program_raw_before + 1}, "
            f"sau=P{program_raw_after + 1}"
        )

    result = {
        "program_number": program_number,
        "program_raw": program_raw_before,
        "parameter_id": PARAMETER_TEST_TIME,
        "test_time_seconds": test_time,
    }

    log.info("[ATEQ] Current program Test Time: %s", result)

    return result
    