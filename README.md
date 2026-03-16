# ONVIF to MQTT Bridge for Home Assistant

A lightweight, rock-solid Python microservice that bridges ONVIF camera events (Motion, Person, Vehicle, Line Crossing) directly to Home Assistant via MQTT. 

## 🚨 The Problem It Solves
The native Home Assistant ONVIF integration relies on a heavy polling loop. If your network drops a single packet, or HA is too busy to process the specific XML payload that says `IsPeople: false`, the sensor gets permanently "stuck" in the Detected/On state until the next event triggers.

## ✨ The Solution
This bridge bypasses Home Assistant's polling entirely. It maintains a dedicated, highly optimized TCP PullPoint session with your camera. When a state changes, it instantly pushes a lightning-fast MQTT message to Home Assistant. 

**Features:**
* **Instant MQTT Push:** Zero latency, zero "stuck" sensors.
* **Home Assistant Auto-Discovery:** No YAML required. Devices appear automatically in HA.
* **Zero Disk Writes:** Logs directly to the Linux journal. It will not destroy your SD card or eMMC storage.
* **Self-Healing:** Automatically rebuilds zombified TCP sockets and survives MQTT broker restarts.
* **Multi-Camera Ready:** Uses `systemd` templates. Run 10 cameras from a single python script.

## ⚙️ Prerequisites
* A Linux host (Debian, Ubuntu, Raspberry Pi OS, Armbian, etc.)
* Python 3
* An MQTT Broker (like the Mosquitto Add-on in Home Assistant)

## 🚀 Installation

**1. Clone the repository and install dependencies:**
```bash
sudo mkdir -p /opt/onvif_bridge
cd /opt/onvif_bridge
sudo wget [https://raw.githubusercontent.com/YOUR_GITHUB_NAME/onvif2mqtt-bridge/main/onvif_monitor.py](https://raw.githubusercontent.com/YOUR_GITHUB_NAME/onvif2mqtt-bridge/main/onvif_monitor.py)
sudo apt update
sudo apt install python3-requests python3-paho-mqtt

http://googleusercontent.com/immersive_entry_chip/0
**2. Create a configuration file for your camera:**
```bash
sudo nano /opt/onvif_bridge/front_door.env
```
Paste your details:
```ini
CAMERA_IP=192.168.0.21
CAMERA_PORT=80
CAMERA_USER=admin
CAMERA_PASS=admin@123
DEVICE_SLUG=front_door
DEVICE_NAME=Front Door Camera
MQTT_BROKER=192.168.0.10
MQTT_PORT=1883
```

**3. Install the Systemd Service:**
```bash
sudo wget -O /etc/systemd/system/onvif-mqtt@.service [https://raw.githubusercontent.com/YOUR_GITHUB_NAME/onvif2mqtt-bridge/main/onvif-mqtt@.service](https://raw.githubusercontent.com/YOUR_GITHUB_NAME/onvif2mqtt-bridge/main/onvif-mqtt@.service)
sudo systemctl daemon-reload
```

**4. Start and Enable the Bridge:**
```bash
sudo systemctl enable --now onvif-mqtt@front_door.service
```

## 📈 Managing the Service
* **View Live Logs:** `sudo journalctl -u onvif-mqtt@front_door.service -f`
* **Restart Service:** `sudo systemctl restart onvif-mqtt@front_door.service`
* **Add a Second Camera:** Create `backyard.env` and run `sudo systemctl enable --now onvif-mqtt@backyard.service`!

## 🔧 Adding Custom Sensors
By default, the script listens for `IsMotion`, `IsPeople`, `IsVehicle`, `IsIntrusion`, `IsLineCross`, `IsRegionEntrance`, and `IsRegionExiting`. 
To add custom smart events from your specific camera brand, simply add the XML key to the `SENSOR_CONFIGS` dictionary at the top of `onvif_monitor.py`.
```

---

### 2. `onvif_monitor.py`
This is the final, hardened script (Whitelist version) we built. 

```python
import os
import sys
import time
import signal
import logging
import json
import requests
import xml.etree.ElementTree as ET
import paho.mqtt.client as mqtt
from requests.auth import HTTPDigestAuth
from datetime import datetime, timedelta

# ==========================================
# CONFIGURATION via Environment Variables
# ==========================================
CAMERA_IP = os.getenv("CAMERA_IP")
PORT = os.getenv("CAMERA_PORT", "80")
USERNAME = os.getenv("CAMERA_USER", "admin")
PASSWORD = os.getenv("CAMERA_PASS", "admin@123")
DEVICE_SERVICE = f"http://{CAMERA_IP}:{PORT}/onvif/service"

MQTT_BROKER = os.getenv("MQTT_BROKER")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))
DEVICE_SLUG = os.getenv("DEVICE_SLUG", "camera")
DEVICE_NAME = os.getenv("DEVICE_NAME", "ONVIF Camera")
MQTT_PREFIX = f"onvif2mqtt/{DEVICE_SLUG}"

# Timeouts
SUBSCRIPTION_TIMEOUT = timedelta(minutes=50) 
PULL_TIMEOUT_SECONDS = 30 
NETWORK_TIMEOUT = 40 

SENSOR_CONFIGS = {
    "IsMotion":         {"name": "Motion",          "class": "motion",    "slug": "motion"},
    "IsPeople":         {"name": "Person Detected", "class": "occupancy", "slug": "person"},
    "IsVehicle":        {"name": "Vehicle Detected", "class": "occupancy", "slug": "vehicle"},
    "IsIntrusion":      {"name": "Intrusion",       "class": "motion",    "slug": "intrusion"},
    "IsLineCross":      {"name": "Line Cross",      "class": "motion",    "slug": "line_cross"},
    "IsRegionEntrance": {"name": "Region Entered",  "class": "motion",    "slug": "region_enter"},
    "IsRegionExiting":  {"name": "Region Exited",   "class": "motion",    "slug": "region_exit"}
}

# ==========================================
# LOGGING SETUP (Disk-friendly, for systemd)
# ==========================================
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")
logger = logging.getLogger(__name__)

if not CAMERA_IP or not MQTT_BROKER:
    logger.error("Missing required Environment Variables: CAMERA_IP and MQTT_BROKER")
    sys.exit(1)

# ==========================================
# SOAP PAYLOADS
# ==========================================
CREATE_PULL_POINT_REQ = f"""<?xml version="1.0" encoding="utf-8"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:wsa="http://www.w3.org/2005/08/addressing" xmlns:tev="http://www.onvif.org/ver10/events/wsdl"><s:Header><wsa:Action>http://www.onvif.org/ver10/events/wsdl/EventPortType/CreatePullPointSubscriptionRequest</wsa:Action><wsa:To>{DEVICE_SERVICE}</wsa:To></s:Header><s:Body><tev:CreatePullPointSubscription><tev:InitialTerminationTime>PT1H</tev:InitialTerminationTime></tev:CreatePullPointSubscription></s:Body></s:Envelope>"""

def get_pull_messages_req(pull_point_url):
    return f"""<?xml version="1.0" encoding="utf-8"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:wsa="http://www.w3.org/2005/08/addressing" xmlns:tev="http://www.onvif.org/ver10/events/wsdl"><s:Header><wsa:Action>http://www.onvif.org/ver10/events/wsdl/PullPointSubscription/PullMessagesRequest</wsa:Action><wsa:To>{pull_point_url}</wsa:To></s:Header><s:Body><tev:PullMessages><tev:Timeout>PT{PULL_TIMEOUT_SECONDS}S</tev:Timeout><tev:MessageLimit>100</tev:MessageLimit></tev:PullMessages></s:Body></s:Envelope>"""

def get_unsubscribe_req(pull_point_url):
    return f"""<?xml version="1.0" encoding="utf-8"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:wsa="http://www.w3.org/2005/08/addressing" xmlns:wsnt="http://docs.oasis-open.org/wsn/b-2"><s:Header><wsa:Action>http://docs.oasis-open.org/wsn/bw-2/SubscriptionManager/UnsubscribeRequest</wsa:Action><wsa:To>{pull_point_url}</wsa:To></s:Header><s:Body><wsnt:Unsubscribe/></s:Body></s:Envelope>"""

# ==========================================
# MONITOR CLASS
# ==========================================
class ONVIFMonitor:
    def __init__(self):
        self.auth = HTTPDigestAuth(USERNAME, PASSWORD)
        self.session = requests.Session()
        self.pull_point_url = None
        self.last_sub_time = None
        self.state = {}
        self.running = False
        
        self.mqtt_client = mqtt.Client(client_id=f"onvif_{DEVICE_SLUG}")
        self.mqtt_client.will_set(f"{MQTT_PREFIX}/status", "offline", retain=True)
        self.mqtt_client.on_connect = self._on_mqtt_connect

    def _on_mqtt_connect(self, client, userdata, flags, rc):
        logger.info("Connected to MQTT Broker. Publishing discovery & status...")
        self.mqtt_client.publish(f"{MQTT_PREFIX}/status", "online", retain=True)
        self._publish_ha_discovery()

    def connect_mqtt(self):
        logger.info(f"Connecting to MQTT Broker at {MQTT_BROKER}:{MQTT_PORT}...")
        try:
            self.mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
            self.mqtt_client.loop_start()
        except Exception as e:
            logger.error(f"Failed to connect to MQTT: {e}")
            sys.exit(1)

    def _publish_ha_discovery(self):
        device_info = {
            "identifiers": [DEVICE_SLUG],
            "name": DEVICE_NAME,
            "manufacturer": "Custom ONVIF Bridge",
            "model": "Python MQTT Relay"
        }

        for onvif_key, config in SENSOR_CONFIGS.items():
            topic = f"homeassistant/binary_sensor/{DEVICE_SLUG}/{config['slug']}/config"
            payload = {
                "name": f"{DEVICE_NAME} {config['name']}",
                "unique_id": f"{DEVICE_SLUG}_{config['slug']}",
                "state_topic": f"{MQTT_PREFIX}/{config['slug']}/state",
                "availability_topic": f"{MQTT_PREFIX}/status",
                "payload_on": "ON",
                "payload_off": "OFF",
                "device_class": config['class'],
                "device": device_info
            }
            self.mqtt_client.publish(topic, json.dumps(payload), retain=True)

    def create_subscription(self):
        logger.info(f"Connecting to {DEVICE_SERVICE} to create PullPointSubscription...")
        headers = {'Content-Type': 'application/soap+xml; charset=utf-8'}
        try:
            response = self.session.post(DEVICE_SERVICE, data=CREATE_PULL_POINT_REQ, headers=headers, auth=self.auth, timeout=10)
            response.raise_for_status()
            
            root = ET.fromstring(response.text)
            address_node = next((el for el in root.iter() if el.tag.endswith('Address')), None)
            
            if address_node is not None and address_node.text:
                self.pull_point_url = address_node.text
                self.last_sub_time = datetime.now()
                logger.info(f"Subscribed successfully. Event endpoint: {self.pull_point_url}")
                return True
            return False
        except Exception as e:
            logger.error(f"Error during subscription: {e}")
            return False

    def unsubscribe(self):
        if not self.pull_point_url:
            return
        headers = {'Content-Type': 'application/soap+xml; charset=utf-8'}
        try:
            self.session.post(self.pull_point_url, data=get_unsubscribe_req(self.pull_point_url), headers=headers, auth=self.auth, timeout=5)
            logger.info("Successfully unsubscribed. Camera resources freed.")
        except Exception:
            pass
        finally:
            self.pull_point_url = None

    def parse_and_process_events(self, xml_data):
        try:
            root = ET.fromstring(xml_data)
        except ET.ParseError:
            return

        notifications = [el for el in root.iter() if el.tag.endswith('NotificationMessage')]
        if not notifications:
            return 

        for notif in notifications:
            items = {item.attrib.get('Name'): item.attrib.get('Value') for item in notif.iter() if item.tag.endswith('SimpleItem')}
            if items:
                self._process_mqtt_states(items)

    def _process_mqtt_states(self, items):
        for onvif_key, config in SENSOR_CONFIGS.items():
            if onvif_key in items:
                is_active = (items[onvif_key].lower() == 'true')
                prev_state = self.state.get(onvif_key)
                
                if is_active and prev_state is not True:
                    logger.info(f">>> {config['name'].upper()} STARTED <<<")
                    self.mqtt_client.publish(f"{MQTT_PREFIX}/{config['slug']}/state", "ON")
                elif not is_active and prev_state is True:
                    logger.info(f">>> {config['name'].upper()} CLEARED <<<")
                    self.mqtt_client.publish(f"{MQTT_PREFIX}/{config['slug']}/state", "OFF")
                
                self.state[onvif_key] = is_active

    def shutdown_handler(self, signum, frame):
        logger.info(f"\nReceived termination signal ({signum}). Initiating shutdown...")
        self.running = False

    def reset_network_session(self):
        logger.warning("Resetting TCP Session...")
        self.session.close()
        self.session = requests.Session()

    def run_forever(self):
        signal.signal(signal.SIGINT, self.shutdown_handler)
        signal.signal(signal.SIGTERM, self.shutdown_handler)

        self.connect_mqtt()
        logger.info(f"Starting ONVIF Monitor for {DEVICE_NAME} ({CAMERA_IP})...")
        self.running = True
        
        while self.running:
            needs_sub = (
                self.pull_point_url is None or 
                self.last_sub_time is None or 
                datetime.now() - self.last_sub_time > SUBSCRIPTION_TIMEOUT
            )
            
            if needs_sub:
                if not self.create_subscription():
                    time.sleep(10)
                    continue

            headers = {'Content-Type': 'application/soap+xml; charset=utf-8'}
            try:
                response = self.session.post(self.pull_point_url, data=get_pull_messages_req(self.pull_point_url), headers=headers, auth=self.auth, timeout=NETWORK_TIMEOUT)
                
                if response.status_code != 200:
                    logger.warning(f"Camera returned HTTP {response.status_code}. Forcing resubscription.")
                    self.pull_point_url = None 
                    time.sleep(2)
                    continue
                
                self.parse_and_process_events(response.text)

            except requests.exceptions.Timeout:
                pass
            except requests.exceptions.ConnectionError:
                logger.warning("Connection dropped.")
                self.reset_network_session()
                self.pull_point_url = None
                time.sleep(5)
            except Exception as e:
                logger.error(f"Unexpected error: {e}")
                self.reset_network_session()
                time.sleep(5)

        self.mqtt_client.publish(f"{MQTT_PREFIX}/status", "offline", retain=True)
        time.sleep(0.5) 
        self.mqtt_client.disconnect()
        self.mqtt_client.loop_stop()
        self.unsubscribe()
        logger.info("Monitor exited cleanly.")
        sys.exit(0)

if __name__ == "__main__":
    monitor = ONVIFMonitor()
    monitor.run_forever()
```

---

### 3. `requirements.txt`
```text
requests==2.31.0
paho-mqtt==1.6.1
```

---

### 4. `onvif-mqtt@.service`
This is the systemd template file.

```ini
[Unit]
Description=ONVIF to MQTT Bridge (%i)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/onvif_bridge
EnvironmentFile=/opt/onvif_bridge/%i.env
ExecStart=/usr/bin/python3 /opt/onvif_bridge/onvif_monitor.py

Restart=always
RestartSec=10
Environment=PYTHONUNBUFFERED=1
StandardOutput=syslog
StandardError=syslog
SyslogIdentifier=onvif-bridge-%i
KillSignal=SIGTERM
TimeoutStopSec=10

[Install]
WantedBy=multi-user.target
```

---

### 5. `example_camera.env`
A template to show users how to fill out their variables.

```ini
CAMERA_IP=192.168.0.21
CAMERA_PORT=80
CAMERA_USER=admin
CAMERA_PASS=admin@123
DEVICE_SLUG=front_door
DEVICE_NAME=Front Door Camera
MQTT_BROKER=192.168.0.10
MQTT_PORT=1883
