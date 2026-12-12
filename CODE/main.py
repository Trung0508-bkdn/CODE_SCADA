
import websockets
import traceback
import sqlite3
import time
import json
import logging
import uuid
import struct
from datetime import datetime
from pycomm3 import CIPDriver
from ATEQ import (
    connect_ateq,
    read_realtime,
    get_current_program,
    read_realtime_units,
    get_last_result,
)
from test1 import read_current_test_time
from test_reconnect import read_test_time
import logging
from datetime import datetime

# Cau hinh logging: chi hien thi tren Terminal
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[
        logging.StreamHandler()
    ],
    force=True
)
logging.getLogger("pycomm3").setLevel(logging.WARNING)

log = logging.getLogger(__name__)

log.info("Bat dau chuong trinh")
SHOW_HEX = True
DB_PATH = "test_result.db"
connected_clients = set()
ATEQ_IP = "192.168.1.3" # Địa chỉ IP giả định của ATEQ
STEP_TEST = 6
#ateq_manager = ATEQ_Manager()
INPUT_ASSEMBLY = 101
OUTPUT_ASSEMBLY = 100
CLASS_CODE = 0x04
ATTRIBUTE = 3
WRITE_TABLE_SIZE = 255
CMD_TIMEOUT = 3.0

# Các mã lệnh (Command Words)
CMD_PROGRAM_SELECTION = 0x0008
CMD_READ_PARAMETERS = 0x0020
CMD_READ_PROGRAM_NAME = 0x2000
CMD_READ_LAST_RESULT = 0x8000


# WebSocket

def handle_client(websocket):
    print("Client connected:", websocket.remote_address)
    connected_clients.add(websocket)

    try:
       for message in websocket:
            # Kiem tra message co phai JSON hop le khong
            try:
                json.loads(message)
            except (json.JSONDecodeError, TypeError):
                print("[WS] Bo qua message khong phai JSON:", message)
                continue

            # Chuyen tiep nguyen JSON den cac client khac
            for client in tuple(connected_clients):
                # Khong gui nguoc lai cho client vua gui message
                if client is websocket:
                    continue

                try:
                    client.send(message)

                except websockets.exceptions.ConnectionClosed:
                    connected_clients.discard(client)
                    print("[WS] Da loai bo client mat ket noi")

                except Exception as e:
                    connected_clients.discard(client)
                    print("[WS] Loi gui du lieu:", e)

    except websockets.exceptions.ConnectionClosed:
        print("[WS] Client disconnected:", websocket.remote_address)

    except Exception as e:
        print("[WS] Client error:", e)
        traceback.print_exc()

    finally:
        connected_clients.discard(websocket)
        print("[WS] Client removed:", websocket.remote_address)

def run_server():
    websockets.serve(
        handle_client, "0.0.0.0", 8765, ping_interval=20, ping_timeout=20
    )
    print("WebSocket server running: ws://0.0.0.0:8765")

# ATEQ

def gen_tray_code(cycle_start_time_iso):
    if not cycle_start_time_iso:
        return None
    digits = ""
    for c in cycle_start_time_iso:
        if c.isdigit():
            digits += c
    return digits


# Main loop
async def main():
    cycle_id = None
    tray_code = None
    while True:
        try:
            # Chạy server nền, không chặn main loop.
            run_server()
            time.sleep(0.1)
            # conn = connect_db()
            # create_table(conn)
            # cursor = conn.cursor()
            # connect websocket with python
            client = await websockets.connect("ws://127.0.0.1:8765")
            # connect ATEQ
            ateq = connect_ateq(ATEQ_IP)
            while True:
                try:
                    print("Main loop running...")
                    response = None
                    try:
                        if ateq is None:
                            raise ConnectionError("ATEQ chua ket noi")

                        response = ateq.generic_message(
                            service=0x0E,
                            class_code=0x04,
                            instance=101,
                            attribute=3,
                            request_data=b"",
                            connected=False,
                            name="check_ateq_connection",
                        )

                        if response is None or response.error:
                            raise ConnectionError("ATEQ khong phan hoi hop le")

                    except Exception as e:
                        log.warning("[ATEQ] Kiem tra ket noi that bai: %s", e)
                        response = None

                    # khoi tao bien check ket noi client
                    countClientNotConnected = 0
                    # check client connection and check database connection and check ATEQ connection
                    if client.state.name == "OPEN" and ateq and response is not None and not response.error:
                        print("Client and database connection are alive. Sending message...")
                        #await client.send("Hello from main loop")

                        try:
                            # Hàm trả về dictionary {step_code, cycle_end, pressure, leak...}
                            cur_ateq = read_realtime(ateq)

                            if cur_ateq is None:
                                raise IOError("Khong doc duoc du lieu (None)")
                            print(
                                f"Step={cur_ateq['step_code']} | "
                                f"Status=0x{cur_ateq['status_word']:04X} | "
                                f"Pressure={cur_ateq['pressure']} | "
                                f"Pressure unit code={cur_ateq['pressure_unit_code']} | "
                                f"Leak={cur_ateq['leak']} | "
                                f"Leak unit code={cur_ateq['leak_unit_code']} | "
                                f"Cycle end={cur_ateq['cycle_end']}"
                            )
                            step_code = cur_ateq["step_code"]
                            cycle_end = cur_ateq["cycle_end"]
                            alarm = cur_ateq["alarm"]
                            if alarm:
                                print("ATEQ dang bao Alarm")
                                continue


                        except (IOError, TimeoutError) as e:
                            log.error(f"[CHECK] Mat ket noi ATEQ: {e}")
                            continue
                        except Exception as e:
                            log.error(f"[CHECK] Loi: {e}")
                            continue

                        if step_code != STEP_TEST:
                            print("Máy chưa vào trạng thái đo. Chờ 1 giây và kiểm tra lại...")
                            time.sleep(1)
                            continue
                        if step_code == STEP_TEST:
                            print ("Máy đã vào trạng thái đo")
                            if cycle_id is None:
                                cycle_start_time = datetime.now().isoformat(timespec="seconds")
                                cycle_id = str(uuid.uuid4()).upper()
                                tray_code = gen_tray_code(cycle_start_time)
                                log.info(f"[MEASURE] CYCLE START | ID={cycle_id} | Tray_code={tray_code}")
                                try:
                                    program_number = get_current_program(ateq)
                                    
                                    print(f"[MEASURE] Current Program: {program_number+1}")
                                except Exception as e:
                                    log.warning(f"[MEASURE] Khong lay duoc ten program: {type(e).__name__}: {e}")
                                    program_name = ""

                                test_start = time.monotonic()
                                pressure_array = []
                                leak_array = []
                                
                            counter_loop = 0
                            while step_code == STEP_TEST:

                                print("Đọc trạng thái thời gian thực")
                                try:
                                    cur_ateq = read_realtime(ateq)
                                    step_code =  cur_ateq["step_code"]
                                    cycle_end = cur_ateq["cycle_end"]
                                    alarm = cur_ateq["alarm"]
                                    if alarm:
                                        print("ATEQ dang bao Alarm")
                                    counter_loop += 1
                                    if counter_loop == 5 :
                                            pressure_array.append(cur_ateq["pressure"])
                                            leak_array.append(cur_ateq["leak"])
                                            test_time_now = round(time.monotonic() - test_start, 3)
                                            print ("Lưu dữ liệu real time vào mảng và truyền lên fe bằng ws")
                                            units = read_realtime_units(ateq)

                                            payload = {
                                                "id": cycle_id,
                                                "trayCode": tray_code,
                                               "programName": f"PR{program_number+1}",
                                                "status": "N/A",
                                                
                                                "testTime": test_time_now, # thời gian đã vào chu trình test được bao lâu
                                                "settingCycleTime": read_test_time(ateq),
                                                "actualPressure": cur_ateq["pressure"],
                                                "actualLeak": cur_ateq["leak"],
                                                "pressureUnit": units["pressure_unit"],
                                                "leakUnit": units["leak_unit"],
                                                "dataPressure": pressure_array,
                                                "dataLeak": leak_array,
                                                "startTime": cycle_start_time,
                                                "endTime": "null",
                                                "cycleEnd": cycle_end
                                                }
                                            print(payload)
                                            client.send(json.dumps(payload))
                                            counter_loop = 0
                                            # if test_time_now >= read_current_program_test_time(ateq)["test_time_seconds"]:
                                            #     print("Đã đạt thời gian chu trình test")
                                            #     await asyncio.sleep(5)
                                            #     break
                                    time.sleep(0.2)
                                except (IOError, TimeoutError) as e:
                                    log.error(f"[MEASURE] Mat ket noi: {e}")
                                    break 
                        print("Đọc giá trị cycle end real time để xác định thời điểm kết thúc")

                        # cycle_end = True
                        while cycle_end is False:
                            print("Chờ đợi tín hiệu cycle end để đọc last results")
                            try:
                                cur_ateq = read_realtime(ateq)
                                cycle_end = cur_ateq["cycle_end"]
                                alarm = cur_ateq["alarm"]
                                if alarm:
                                    print("ATEQ dang bao Alarm")
                                time.sleep(0.2)
                            except (IOError, TimeoutError) as e:
                                log.error(f"[CHECK] Khong the doc trang thai cycle end: {e}")
                            time.sleep(0.2)


                        print("Kết thúc quá trình đo")

                        try:
                            last = get_last_result(ateq)
                        except Exception as e:
                            log.error(f"[MEASURE] Loi khi doc last result: {e}")
                            last = {"result": "N/A", "pressure": 0.0, "leak": 0.0}

                        print("Doc gia tri ap suat va ro ri sau khi do")
                        actual_pressure = last["pressure"] 
                        actual_leak     = last["leak"]
                        status = last["status"]

                        cycle_end_time = datetime.now().isoformat(timespec="seconds")
                        if test_start:
                            test_duration = round(time.monotonic() - test_start, 3)
                        else:
                            test_duration = 0
                        print("Đọc giá trị cycle end")
                        print("Máy đã hoàn thành việc đo")
                        final_data = {
                            # "id": cycle_id,
                            # "trayCode": tray_code,
                            # "programName": f"PR{program_number + 1}",

                            # "status": status,  # PASS, FAIL hoac UNKNOWN
                            # "testTime": test_time_now,
                            # "settingTime": read_current_test_time(ateq),

                            # "startTime": cycle_start_time,
                            # "endTime": cycle_end_time,

                            # "actualPressure": actual_pressure,
                            # "actualLeak": actual_leak,
                            # "pressureUnit": units["pressure_unit"],
                            # "leakUnit": units["leak_unit"],

                            # "dataPressure": pressure_array,
                            # "dataLeak": leak_array,
                            # "cycleEnd": True,
                            "id": cycle_id,
                            "trayCode": tray_code,
                            "programName": f"PR{program_number + 1}",
                            "startTime": cycle_start_time,
                            "endTime": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                            "pressureUnit": units["pressure_unit"],
                            "leakUnit": units["leak_unit"],
                            "actualPressure": actual_pressure,
                            "actualLeak": actual_leak,
                            "testTime": test_time_now,
                            "settingCycleTime": read_current_test_time(ateq),
                            "dataPressure": pressure_array,
                            "dataLeak": leak_array,
                            "status": status,
                            "cycleEnd": True
                    }
                        print("Đọc kết quả lưu vào db")
                        print(final_data)
                        # insert_result(conn, final_data)
                        await client.send(json.dumps(final_data))

                        # reset state
                        cycle_id = None
                        tray_code = None
                        cycle_start_time = None
                        pressure_array = []
                        leak_array = []
                        # await asyncio.sleep(10) 

                    else:
                        print("Client or database or ATEQ connection lost. Reconnecting...")
                        countClientNotConnected += 1
                        # reconnect WS
                        if countClientNotConnected >= 3:
                            print("Client connection lost for 3 times. Exiting...")
                            break
                        if client.state.name != "OPEN":
                            client = await websockets.connect("ws://127.0.0.1:8765")
                        # reconnect DB
                        # if not conn:
                        #     conn = connect_db()
                        #     cursor = conn.cursor()
                        # ATEQ connection 
                        if not ateq:
                            try:
                                if ateq is not None:
                                    ateq.close()
                            except Exception:
                                pass
                                # Tao connection moi
                            ateq = connect_ateq(ATEQ_IP)
                except Exception as e:
                    print("Loi", e)
        except Exception as e:
            print("SERVER ERROR:", e)
            traceback.print_exc()

            print("Restart server after 5 seconds...")
            time.sleep(5)
        


if __name__ == "__main__":
    main()
