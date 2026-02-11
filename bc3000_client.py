import os
import serial
import time
import json
import threading
import websocket
import select
from datetime import datetime
from pprint import pprint

# --- Configuration ---
# Serial Port Config
SERIAL_PORT = '/dev/ttyS0'  # Change to your specific port (e.g., '/dev/ttyUSB0')
BAUD_RATE = 9600
PARITY = serial.PARITY_NONE
STOP_BITS = serial.STOPBITS_ONE
BYTE_SIZE = serial.SEVENBITS
TIMEOUT = 1

# Health Check Config
HEALTH_CHECK_INTERVAL = 5  # seconds

# WebSocket Config
WS_URL = "ws://localhost:8000/ws/mindray-bc3000/?client_type=machine"

# Global WebSocket object
ws = None
ws_connected = False
serial_is_connected = False

def on_message(ws, message):
    try:
        data = json.loads(message)
        print(f"[WS] Received: {data}")
        
        if data.get('type') == 'command' and data.get('command') == 'get_status':
            print("[WS] Received Status Request - Replying...")
            # Reply with Gateway Status
            if serial_is_connected:
                 ws.send(json.dumps({
                    'type': 'status',
                    'status': 'listening',
                    'message': 'Listening for Data...'
                }))
            else:
                 ws.send(json.dumps({
                    'type': 'status',
                    'status': 'disconnected',
                    'message': 'Serial Disconnected'
                }))

    except Exception as e:
        print(f"[WS] Message Error: {e}")

def on_error(ws, error):
    print(f"[WS] Error: {error}")

def on_close(ws, close_status_code, close_msg):
    global ws_connected
    ws_connected = False
    print("[WS] Closed")
    # Auto-reconnect logic could go here, but we'll relying on the main loop or a separate thread to keep it alive?
    # Actually, websocket.WebSocketApp.run_forever blocks. We need to run it in a thread.

def on_open(ws):
    global ws_connected
    ws_connected = True
    print("[WS] Connected to Backend")
    ws_connected = True
    print("[WS] Connected to Backend")
    # Send identification & initial status
    if serial_is_connected:
        ws.send(json.dumps({
            'type': 'status',
            'status': 'listening',
            'message': 'Listening for Data...'
        }))
    else:
        ws.send(json.dumps({
            'type': 'status',
            'status': 'disconnected',
            'message': 'Client Connected but Serial Offline'
        }))

def start_websocket():
    global ws
    # websocket.enableTrace(True)
    while True:
        try:
            print(f"[WS] Connecting to {WS_URL}...")
            ws = websocket.WebSocketApp(WS_URL,
                                      on_open=on_open,
                                      on_message=on_message,
                                      on_error=on_error,
                                      on_close=on_close)
            
            # run_forever blocks until connection closes
            ws.run_forever(reconnect=5) 
            time.sleep(2) # Wait before retry if run_forever returns (e.g. failed init)
        except Exception as e:
            print(f"[WS] Connection failed: {e}")
            time.sleep(5)

def send_to_backend(data_type, payload):
    """Send data to backend via WebSocket."""
    global ws, ws_connected
    if ws and ws_connected:
        try:
            message = {
                'type': data_type, # 'data' or 'status'
            }
            if data_type == 'data':
                message['data'] = payload
            else:
                message.update(payload) # merge status fields
                
            ws.send(json.dumps(message))
            print(f"[WS] Sent {data_type} message")
        except Exception as e:
            print(f"[WS] Send failed: {e}")
    else:
        print("[WS] Not connected, cannot send data")

# --- Parser Logic (Based on provided BC-300 Plus) ---

def parse_bc3000_data(raw_data: str) -> dict:
    """Parse raw data from Mindray BC-3000 (Based on BC-300 Plus)."""
    
    # Clean the data - remove STX (0x02) and EOF (0x1A) markers if present
    data = raw_data.replace('\x02', '').replace('\x1a', '').strip()
    
    result = {
        "device": "Mindray BC-3000",
        "parsed_at": datetime.now().isoformat(),
        "sample_info": {},
        "results": [],
        "raw_data": raw_data[:50] + "..." # Snippet
    }
    
    try:
        # Based on user's snippet, the data seems to have a fixed structure.
        # Header: 9 chars
        if len(data) < 100: # Basic sanity check
             return None
             
        # header = data[:9]
        data = data[9:]
        
        # Sample ID: 12 digits
        sample_id = data[:12]
        result["sample_info"]["sample_id"] = sample_id.lstrip('0') or '0'
        data = data[12:]
        
        # Skip 1 char separator
        data = data[1:]
        
        # Date: MMDDYYYY (8 chars) + Time: HHMM (4 chars)
        date_str = data[:8]
        time_str = data[8:12]
        
        try:
            month = int(date_str[:2])
            day = int(date_str[2:4])
            year = int(date_str[4:8])
            hour = int(time_str[:2])
            minute = int(time_str[2:4])
            
            result["sample_info"]["datetime"] = f"{year}-{month:02d}-{day:02d}T{hour:02d}:{minute:02d}:00"
        except:
             result["sample_info"]["datetime"] = datetime.now().isoformat()
             
        data = data[12:]
        
        # Parsing results based on offset - adjusted from user snippet
        # WBC(4), LYM#(4), MID#(4), GRA#(4) -> /10
        # LYM%(3), MID%(3), GRA%(3) -> /10
        # RBC(3) -> /100, HGB(3) -> /10
        # gap(1), MCHC(3)/10, gap(1), MCV(3)/10, gap(1), MCH(3)/10, RDWCV(3)/10, HCT(3)/10
        # gap(1), PLT(3), MPV(3)/10, PDW(3)/10, PCT(4)/10000, RDWSD(3)/10
        
        def safe_int(s):
             try: return int(s)
             except: return 0
             
        res = []
        res.append({"parameter": "WBC", "value": safe_int(data[0:4])/10, "unit": "10^9/L"})
        res.append({"parameter": "LYM#", "value": safe_int(data[4:8])/10, "unit": "10^9/L"})
        res.append({"parameter": "MID#", "value": safe_int(data[8:12])/10, "unit": "10^9/L"})
        res.append({"parameter": "GRA#", "value": safe_int(data[12:16])/10, "unit": "10^9/L"})
        
        res.append({"parameter": "LYM%", "value": safe_int(data[16:19])/10, "unit": "%"})
        res.append({"parameter": "MID%", "value": safe_int(data[19:22])/10, "unit": "%"})
        res.append({"parameter": "GRA%", "value": safe_int(data[22:25])/10, "unit": "%"})
        
        pos = 25
        res.append({"parameter": "RBC", "value": safe_int(data[pos:pos+3])/100, "unit": "10^12/L"})
        pos += 3
        res.append({"parameter": "HGB", "value": safe_int(data[pos:pos+3])/10, "unit": "g/dL"})
        pos += 3
        
        pos += 1 # gap
        res.append({"parameter": "MCHC", "value": safe_int(data[pos:pos+3])/10, "unit": "g/dL"})
        pos += 3
        pos += 1 # gap
        res.append({"parameter": "MCV", "value": safe_int(data[pos:pos+3])/10, "unit": "fL"})
        pos += 3
        pos += 1 # gap
        res.append({"parameter": "MCH", "value": safe_int(data[pos:pos+3])/10, "unit": "pg"})
        pos += 3
        res.append({"parameter": "RDW-CV", "value": safe_int(data[pos:pos+3])/10, "unit": "%"})
        pos += 3
        res.append({"parameter": "HCT", "value": safe_int(data[pos:pos+3])/10, "unit": "%"})
        pos += 3
        pos += 1 # gap
        
        res.append({"parameter": "PLT", "value": safe_int(data[pos:pos+3]), "unit": "10^9/L"})
        pos += 3
        res.append({"parameter": "MPV", "value": safe_int(data[pos:pos+3])/10, "unit": "fL"})
        pos += 3
        res.append({"parameter": "PDW", "value": safe_int(data[pos:pos+3])/10, "unit": "fL"})
        pos += 3
        res.append({"parameter": "PCT", "value": safe_int(data[pos:pos+4])/10000, "unit": "%"})
        pos += 4
        res.append({"parameter": "RDW-SD", "value": safe_int(data[pos:pos+3])/10, "unit": "fL"})
        
        result["results"] = res
        return result
        
    except Exception as e:
        print(f"Error parsing: {e}")
        return None


def start_reader():
    # Start WebSocket in separate thread
    ws_thread = threading.Thread(target=start_websocket, daemon=True)
    ws_thread.start()
    
    print(f"--- BC-3000 Client Started ---")
    print(f"--- Serial: {SERIAL_PORT} @ {BAUD_RATE} ---")
    print(f"--- WebSocket: {WS_URL} ---")

    global ws, serial_is_connected
    # Wait for WebSocket to connect (optional, but good for initial status)
    print("Waiting for WebSocket connection...")
    while not ws_connected:
        time.sleep(1)

    while True:
        try:
            with serial.Serial(port=SERIAL_PORT, 
                               baudrate=BAUD_RATE, 
                               parity=PARITY, 
                               stopbits=STOP_BITS, 
                               bytesize=BYTE_SIZE, 
                               timeout=0.1,  # Non-blocking read mostly
                               write_timeout=1) as ser:
                
                print("--- Serial Connected ---")
                serial_is_connected = True
                
                # Clear buffer on connect to avoid processing stale data
                ser.reset_input_buffer()
                print("--- Input Buffer Cleared ---")

                print("--- Serial Connected ---")
                serial_is_connected = True
                send_to_backend('status', {'status': 'listening', 'message': f'Listening on {SERIAL_PORT}'})

                last_health_check = time.time()
                input_buffer = b""
                
                while True:
                    try:
                        # Periodic Health Check (every 5 seconds)
                        current_time = time.time()
                        if current_time - last_health_check >= HEALTH_CHECK_INTERVAL:
                            # 1. Active Probing: Write a NULL byte
                            # If the device is disconnected, this should raise an exception or timeout
                            try:
                                ser.write(b'\x00')
                                ser.flush() # Ensure it's sent
                            except (serial.SerialException, serial.SerialTimeoutException, OSError) as e:
                                raise serial.SerialException(f"Active probe failed (Write Error): {e}")

                            # 2. Check if device file still exists (for USB devices)
                            if not os.path.exists(SERIAL_PORT):
                                raise serial.SerialException(f"Device file {SERIAL_PORT} removed")
                            
                            last_health_check = current_time
                            print(f"[Serial] Health check OK at {current_time:.0f}")
                        
                        # Read Loop with STX/ETX Framing
                        if ser.in_waiting > 0:
                            # Read in chunks
                            chunk = ser.read(ser.in_waiting)
                            if chunk:
                                # Log raw bytes for debugging
                                if os.path.exists("bc3000_raw.log") and os.path.getsize("bc3000_raw.log") > 10 * 1024 * 1024:
                                     # Rotate log if > 10MB
                                     try:
                                         os.rename("bc3000_raw.log", "bc3000_raw.log.bak")
                                     except: pass
                                     
                                with open("bc3000_raw.log", "ab") as logparams:
                                    logparams.write(chunk)
                                
                                input_buffer += chunk
                                
                                # Process buffer for complete frames
                                # Frame format: STX (\x02) ... ETX/EOF (\x1a)
                                while b'\x02' in input_buffer and b'\x1a' in input_buffer:
                                    stx_index = input_buffer.find(b'\x02')
                                    etx_index = input_buffer.find(b'\x1a')
                                    
                                    if etx_index > stx_index:
                                        # We have a full packet
                                        packet = input_buffer[stx_index:etx_index+1]
                                        
                                        # Decode and process
                                        try:
                                            # Remove control chars for parsing logic
                                            decoded_data = packet.decode('utf-8', errors='replace')
                                            
                                            print(f"[Serial] Processing packet: {len(packet)} bytes")
                                            parsed = parse_bc3000_data(decoded_data)
                                            if parsed:
                                                pprint(parsed['sample_info'])
                                                send_to_backend('data', parsed)
                                                send_to_backend('status', {'status': 'data_processed', 'message': f'Data Processed'})
                                            else:
                                                 print(f"[Serial] Failed to parse extracted packet")
                                                 
                                        except Exception as e:
                                            print(f"[Serial] Packet processing error: {e}")
                                            
                                        # Remove processed part from buffer
                                        input_buffer = input_buffer[etx_index+1:]
                                        
                                    elif etx_index < stx_index:
                                        # Orphaned ETX before STX, discard garbage
                                        input_buffer = input_buffer[stx_index:]
                                    else:
                                        # Should not happen given the while logic
                                        break
                                        
                                # Safety: Trim buffer if it gets too large (e.g. no ETX found)
                                if len(input_buffer) > 10000:
                                    print("[Serial] Buffer too large, clearing...")
                                    input_buffer = b""
                                
                        time.sleep(0.05)
                        
                    except (serial.SerialException, OSError, IOError) as e:
                        # Any exception in the read loop means disconnection
                        print(f"[Serial] I/O Error detected: {e}")
                        raise serial.SerialException(f"Connection lost: {e}")


                    
                            # time.sleep(0.01)

        except serial.SerialException as e:
            print(f"Error: Could not open serial port {SERIAL_PORT}. {e}")
            serial_is_connected = False
            send_to_backend('status', {'status': 'serial_error', 'message': f'Serial Error: {e}'})
            send_to_backend('status', {'status': 'serial_disconnected', 'message': f'Serial Disconnected'}) # Ensure UI updates
            time.sleep(5) # Wait before retry
        except KeyboardInterrupt:
            print("\nStopping...")
            break
        except Exception as e:
             print(f"Unexpected Error: {e}")
             send_to_backend('status', {'status': 'error', 'message': f'Error: {e}'})
             time.sleep(5)
        finally:
             if 'ser' in locals() and ser.is_open:
                 pass # Context manager handles close, but we might want to notify backend
             # We should send disconnected if we are dropping out of the serial loop
             send_to_backend('status', {'status': 'serial_disconnected', 'message': 'Serial Port Closed'})
             time.sleep(1)

if __name__ == "__main__":
    start_reader()
