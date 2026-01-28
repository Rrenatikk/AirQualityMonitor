import os
import paho.mqtt.client as mqtt
import ssl
import threading
import json
import time
import math
import uuid
from datetime import datetime
from flask import Flask, render_template, request, redirect, url_for, jsonify, send_from_directory
from flask_sqlalchemy import SQLAlchemy
from flask_login import LoginManager, UserMixin, login_user, login_required, logout_user, current_user
from werkzeug.security import generate_password_hash, check_password_hash
from datetime import timedelta

from pywebpush import webpush, WebPushException

app = Flask(__name__)
app.config['SECRET_KEY'] = 'my_very_secret_key_change_this'

db_user = os.environ.get('POSTGRES_USER', 'postgres')
db_password = os.environ.get('POSTGRES_PASSWORD', 'password')
db_host = os.environ.get('POSTGRES_HOST', 'localhost')
db_name = os.environ.get('POSTGRES_DB', 'kronos_db')

app.config['SQLALCHEMY_DATABASE_URI'] = f'postgresql://{db_user}:{db_password}@{db_host}:5432/{db_name}'
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

db = SQLAlchemy(app)
login_manager = LoginManager()
login_manager.init_app(app)
login_manager.login_view = 'login'

VAPID_PUBLIC_KEY = "BO5tGYXLqYIqIQsZLGViJa9MhSc-i_YtOPnI5lxdV6BXtiSxQ18lvFgyCXegqKdN-4qhFFIXT40vQjReNRmsKeU"
VAPID_PRIVATE_KEY = "IQr41iqWcJrSrPpRrId1JWcaD1piG-mTVbz_aNwvBxA"
VAPID_CLAIMS = {"sub": "mailto:moskalenkorenat@gmail.com"}

devices_data_cache = {}
mqtt_clients_pool = {}

push_cooldowns = {}


class User(UserMixin, db.Model):
    id = db.Column(db.Integer, primary_key=True)
    username = db.Column(db.String(150), unique=True, nullable=False)
    password_hash = db.Column(db.String(200), nullable=False)
    is_admin = db.Column(db.Boolean, default=False)

    rooms = db.relationship('Room', backref='owner', lazy=True, cascade="all, delete-orphan")

    def set_password(self, password):
        self.password_hash = generate_password_hash(password)

    def check_password(self, password):
        return check_password_hash(self.password_hash, password)


class Room(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(100), nullable=False)
    owner_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)

    room_volume = db.Column(db.Float, default=54.0)
    people_count = db.Column(db.Integer, default=1)

    windows_count = db.Column(db.Integer, default=0)

    co2_threshold = db.Column(db.Integer, default=1000)
    devices = db.relationship('Device', backref='room', lazy=True)


class Device(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    serial_number = db.Column(db.String(100), unique=True, nullable=False)

    room_id = db.Column(db.Integer, db.ForeignKey('room.id'), nullable=True)

    mqtt_server = db.Column(db.String(100), default="147.232.205.176")
    mqtt_port = db.Column(db.Integer, default=8883)
    mqtt_login = db.Column(db.String(100), default="student")
    mqtt_password = db.Column(db.String(100), default="dgRk9cQ8sU4fCO")
    base_topic = db.Column(db.String(200), nullable=False)

    measurements = db.relationship('Measurement', backref='device', lazy=True, cascade="all, delete-orphan")


class Measurement(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    device_id = db.Column(db.Integer, db.ForeignKey('device.id'), nullable=False)
    timestamp = db.Column(db.DateTime, default=datetime.utcnow)

    co2 = db.Column(db.Float)
    pm1_0 = db.Column(db.Float)
    pm2_5 = db.Column(db.Float)
    pm10 = db.Column(db.Float)
    aqi = db.Column(db.Integer)
    iaq = db.Column(db.Integer)

    ow_pm2_5 = db.Column(db.Float)
    ow_pm10 = db.Column(db.Float)
    ow_aqi = db.Column(db.Integer)


class PushSubscription(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)
    endpoint = db.Column(db.String(500), nullable=False)
    keys = db.Column(db.Text, nullable=False)


def send_web_push(user_id, title, message):
    with app.app_context():
        subs = PushSubscription.query.filter_by(user_id=user_id).all()
        payload = json.dumps({"title": title, "body": message})

        for sub in subs:
            try:
                sub_info = {"endpoint": sub.endpoint, "keys": json.loads(sub.keys)}
                webpush(
                    subscription_info=sub_info,
                    data=payload,
                    vapid_private_key=VAPID_PRIVATE_KEY,
                    vapid_claims=VAPID_CLAIMS
                )
                print(f"✅ Push sent to user {user_id}")
            except WebPushException as ex:
                if ex.response and ex.response.status_code == 410:
                    db.session.delete(sub)
                    db.session.commit()
                print(f"❌ Push failed: {ex}")


def on_connect_maker(device_ids_on_this_broker):
    def on_connect(client, userdata, flags, rc, properties=None):
        if rc == 0:
            print(f"\n✅ Connected to broker! Subscribing for devices: {device_ids_on_this_broker}")
            with app.app_context():
                for dev_id in device_ids_on_this_broker:
                    dev = db.session.get(Device, dev_id)
                    if dev:
                        client.subscribe(f"{dev.base_topic}/data")
                        client.subscribe(f"{dev.base_topic}/status")
        else:
            print(f"❌ Connection failed code: {rc}")

    return on_connect


def on_message(client, userdata, msg):
    try:
        topic = msg.topic
        payload = msg.payload.decode("utf-8")

        with app.app_context():
            if topic.endswith("/data"):
                parent_topic = topic[:-5]
                msg_type = "data"
            elif topic.endswith("/status"):
                parent_topic = topic[:-7]
                msg_type = "status"
            else:
                return

            device = Device.query.filter_by(base_topic=parent_topic).first()
            if device:
                dev_id = device.id
                if dev_id not in devices_data_cache: devices_data_cache[dev_id] = {}
                devices_data_cache[dev_id]["last_updated"] = time.time()

                try:
                    data_json = json.loads(payload)
                except:
                    data_json = None

                if msg_type == "status":
                    if isinstance(data_json, dict) and "status" in data_json:
                        devices_data_cache[dev_id]["status"] = data_json["status"]
                    elif isinstance(data_json, dict):
                        devices_data_cache[dev_id].update(data_json)
                        devices_data_cache[dev_id]["status"] = "online"
                    else:
                        devices_data_cache[dev_id]["status"] = payload

                elif msg_type == "data" and isinstance(data_json, dict):
                    devices_data_cache[dev_id]["status"] = "online"

                    raw_data = {}
                    weather_data = {}

                    if "metrics" in data_json:
                        for item in data_json["metrics"]:
                            name = item.get("name")
                            val = item.get("value")

                            if val is not None:
                                if name == "co2":
                                    raw_data["co2"] = float(val)
                                elif name == "pm1_0":
                                    raw_data["pm1_0"] = float(val)
                                elif name == "pm2_5":
                                    raw_data["pm2_5"] = float(val)
                                elif name == "pm10":
                                    raw_data["pm10"] = float(val)
                                elif name == "iaq":
                                    raw_data["iaq"] = int(val)
                                elif name == "aqi":
                                    raw_data["aqi"] = int(val)
                                elif name == "openweather_aqi":
                                    weather_data["aqi"] = int(val)
                                elif name == "openweather_pm2_5":
                                    weather_data["pm2_5"] = float(val)
                                elif name == "openweather_pm10":
                                    weather_data["pm10"] = float(val)

                    devices_data_cache[dev_id].update({
                        "raw_data": raw_data,
                        "openweather_data": weather_data
                    })

                    if 'co2' in raw_data:
                        current_co2 = raw_data['co2']
                        room = device.room

                        if room:
                            now = time.time()
                            last_sent = push_cooldowns.get(dev_id, 0)

                            if current_co2 >= room.co2_threshold and (now - last_sent) > 60:
                                send_web_push(
                                    user_id=room.owner_id,
                                    title=f"🔴 {room.name}: Poor Air Quality",
                                    message=f"CO2 reached {int(current_co2)} ppm. Open the windows for some fresh air!"
                                )
                                push_cooldowns[dev_id] = now

                            elif current_co2 <= 550 and room.windows_count > 0:
                                if (now - last_sent) > 60:
                                    send_web_push(
                                        user_id=room.owner_id,
                                        title=f"🟢 {room.name}: Fresh Air Restored",
                                        message=f"CO2 dropped to {int(current_co2)} ppm. Air is fresh, you can close the windows."
                                    )
                                    push_cooldowns[dev_id] = now

                                    room.windows_count = 0
                                    db.session.commit()
                                    print(f"🔄 Auto-reset: Windows closed virtually for {room.name}")

                        try:
                            new_meas = Measurement(
                                device_id=dev_id,
                                co2=raw_data.get('co2'),
                                pm1_0=raw_data.get('pm1_0'),
                                pm2_5=raw_data.get('pm2_5'),
                                pm10=raw_data.get('pm10'),
                                aqi=raw_data.get('aqi'),
                                iaq=raw_data.get('iaq'),
                                ow_pm2_5=weather_data.get('pm2_5'),
                                ow_pm10=weather_data.get('pm10'),
                                ow_aqi=weather_data.get('aqi')
                            )
                            db.session.add(new_meas)
                            db.session.commit()
                            print(f"💾 All data saved successfully. (CO2: {current_co2})")
                        except Exception as e:
                            print(f"⚠️ DB Save Error: {e}")

    except Exception as e:
        print(f"MQTT Error: {e}")


def update_mqtt_subscriptions():
    global mqtt_clients_pool
    with app.app_context():
        devices = Device.query.all()
        brokers_map = {}
        for dev in devices:
            key = f"{dev.mqtt_server}:{dev.mqtt_port}:{dev.mqtt_login}"
            if key not in brokers_map: brokers_map[key] = {"config": dev, "ids": []}
            brokers_map[key]["ids"].append(dev.id)

        for key, info in brokers_map.items():
            if key not in mqtt_clients_pool:
                dev = info["config"]
                client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
                if dev.mqtt_login and dev.mqtt_password:
                    client.username_pw_set(dev.mqtt_login, dev.mqtt_password)
                if dev.mqtt_port == 8883:
                    context = ssl.create_default_context()
                    context.check_hostname = False
                    context.verify_mode = ssl.CERT_NONE
                    client.tls_set_context(context)
                client.on_connect = on_connect_maker(info["ids"])
                client.on_message = on_message
                try:
                    client.connect(dev.mqtt_server, dev.mqtt_port, 60)
                    client.loop_start()
                    mqtt_clients_pool[key] = client
                except Exception as e:
                    print(f"❌ Failed {dev.mqtt_server}: {e}")


def start_mqtt_background():
    while True:
        try:
            update_mqtt_subscriptions()
        except Exception as e:
            print(f"Manager Error: {e}")
        time.sleep(10)


def calculate_prediction(room, current_co2, weather_data):
    if current_co2 is None: return None

    outdoor_aqi = weather_data.get("aqi", 1)
    outdoor_pm25 = weather_data.get("pm2_5", 0.0)

    C_outdoor = 420.0
    Target_Fresh = 550.0
    V = room.room_volume
    P = room.people_count
    w_count = room.windows_count if room.windows_count is not None else 0

    CO2_PER_PERSON = 22.0
    G = P * CO2_PER_PERSON * 1000

    lam = 0.3 + (w_count * 3.5) if w_count > 0 else 0.3

    if w_count > 0:
        if outdoor_aqi >= 4 or outdoor_pm25 > 35:
            return {"status": "HAZARD", "msg": "Close Windows!", "time": 0}

        try:
            C_eq = C_outdoor + (G / (V * lam))

            if current_co2 <= C_eq + 10:
                return {"status": "FRESH", "msg": "Max airflow reached", "time": 0}

            effective_target = Target_Fresh

            msg_text = "until fresh"
            if C_eq > Target_Fresh:
                effective_target = C_eq + 10
                msg_text = f"until lowest ({int(effective_target)}ppm)"

            if current_co2 <= effective_target:
                return {"status": "FRESH", "msg": "Air is good", "time": 0}

            numerator = effective_target - C_eq
            denominator = current_co2 - C_eq

            if denominator == 0: denominator = 0.1
            ratio = numerator / denominator
            if ratio <= 0: ratio = 0.001

            t = -(1 / lam) * math.log(ratio)
            minutes_left = abs(int(t * 60))

            return {"status": "VENTILATING", "msg": msg_text, "time": minutes_left}
        except Exception as e:
            print(f"Math Error: {e}")
            return {"status": "VENTILATING", "msg": "Calculating...", "time": 0}

    else:
        if current_co2 >= room.co2_threshold:
            return {"status": "BAD", "msg": "Ventilate NOW!", "time": 0}
        try:
            C_eq = C_outdoor + (G / (V * lam))

            if C_eq > current_co2:
                if current_co2 >= room.co2_threshold:
                    return {"status": "BAD", "msg": "Limit reached", "time": 0}

                numerator = room.co2_threshold - C_eq
                denominator = current_co2 - C_eq

                if numerator / denominator <= 0:
                    return {"status": "STABLE", "msg": "Stable", "time": 999}

                t = -(1 / lam) * math.log(numerator / denominator)
                return {"status": "OK", "msg": "until limit", "time": abs(int(t * 60))}

            else:
                return {"status": "STABLE", "msg": "Dropping naturally", "time": 999}
        except:
            return {"status": "OK", "msg": "Stable", "time": 999}


@app.route('/api/simulate_future', methods=['POST'])
@login_required
def simulate_future():
    data = request.json
    room_id = data.get('room_id')
    minutes = int(data.get('minutes', 30))

    cur_co2 = float(data.get('current_co2', 400))
    cur_pm25 = float(data.get('current_pm25', 10))
    out_pm25 = float(data.get('outdoor_pm25', 15))

    room = Room.query.get_or_404(room_id)

    V = room.room_volume
    P = room.people_count
    w_count = room.windows_count if room.windows_count is not None else 0

    C_out_co2 = 420.0
    CO2_PER_PERSON = 22.0
    G_co2 = P * CO2_PER_PERSON * 1000

    lam = 0.3 + (w_count * 3.5)
    t = minutes / 60.0

    C_eq_co2 = C_out_co2 + (G_co2 / (V * lam))
    pred_co2 = C_eq_co2 + (cur_co2 - C_eq_co2) * math.exp(-lam * t)

    if w_count > 0:
        pred_pm25 = out_pm25 + (cur_pm25 - out_pm25) * math.exp(-lam * t)
    else:
        pred_pm25 = cur_pm25

    co2_penalty = max(0, (pred_co2 - 800) / 10)
    pm_idx = pred_pm25 * 3.0
    pred_iaq = pm_idx + co2_penalty
    if pred_iaq > 500: pred_iaq = 500

    return jsonify({
        "predicted_co2": round(pred_co2),
        "predicted_pm25": round(pred_pm25, 1),
        "predicted_iaq": round(pred_iaq),
        "minutes_ahead": minutes
    })


@login_manager.user_loader
def load_user(uid): return User.query.get(int(uid))


@app.route('/register', methods=['GET', 'POST'])
def register():
    if request.method == 'POST':
        username = request.form.get('username')
        if User.query.filter_by(username=username).first(): return "User exists"
        new_user = User(username=username)
        new_user.set_password(request.form.get('password'))
        if User.query.count() == 0: new_user.is_admin = True
        db.session.add(new_user)
        db.session.commit()
        return redirect(url_for('login'))
    return render_template('register.html') if os.path.exists(
        'templates/register.html') else "Please create register.html"


@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        u = User.query.filter_by(username=request.form.get('username')).first()
        if u and u.check_password(request.form.get('password')):
            login_user(u)
            return redirect(url_for('index'))
        return "Invalid credentials"
    return render_template('login.html') if os.path.exists('templates/login.html') else "Please create login.html"


@app.route('/logout')
@login_required
def logout():
    logout_user()
    return redirect(url_for('login'))


@app.route('/')
@login_required
def index():
    if current_user.is_admin:
        return redirect(url_for('admin_dashboard'))

    rooms = Room.query.filter_by(owner_id=current_user.id).all()
    return render_template('index.html', rooms=rooms)


@app.route('/admin')
@login_required
def admin_dashboard():
    if not current_user.is_admin:
        return "Access Denied: Enterprise Admin Only", 403

    users = User.query.all()
    devices_count = Device.query.count()
    rooms_count = Room.query.count()
    total_measurements = Measurement.query.count()

    stats = {
        "mqtt_status": "ONLINE",
        "connected_clients": len(mqtt_clients_pool),
        "total_measurements": f"{total_measurements:,}"
    }

    cet_now = datetime.utcnow() + timedelta(hours=1)
    logs = [{"time": cet_now.strftime("%H:%M:%S"), "type": "SYSTEM",
             "msg": "Kronos Admin Panel initialized. Fetching live feed..."}]

    return render_template('admin.html', users=users, total_devices=devices_count, total_rooms=rooms_count, stats=stats,
                           logs=logs)


@app.route('/api/admin_logs')
@login_required
def get_admin_logs():
    if not current_user.is_admin:
        return jsonify([]), 403

    logs = []
    cet_offset = timedelta(hours=1)

    latest_meas = Measurement.query.order_by(Measurement.timestamp.desc()).limit(15).all()

    for m in latest_meas:
        device = db.session.get(Device, m.device_id)
        serial = device.serial_number if device else "UNKNOWN"
        room_name = device.room.name if device and device.room else "Unassigned"

        local_time = m.timestamp + cet_offset

        if m.co2 and m.co2 > 1000:
            log_type = "ALERT"
            msg = f"High CO2 ({int(m.co2)} ppm) detected in {room_name} (Node: {serial})"
        else:
            log_type = "DATA"
            msg = f"Data received from {serial} ({room_name}) - CO2: {int(m.co2) if m.co2 else 'N/A'} ppm"

        logs.append({
            "time": local_time.strftime("%H:%M:%S"),
            "type": log_type,
            "msg": msg
        })

    return jsonify(logs)


@app.route('/sw.js')
def service_worker():
    response = send_from_directory('static', 'sw.js')
    response.headers['Content-Type'] = 'application/javascript'
    response.headers['Service-Worker-Allowed'] = '/'
    return response


@app.route('/api/subscribe', methods=['POST'])
@login_required
def subscribe():
    sub_data = request.get_json()
    endpoint = sub_data['endpoint']
    keys = json.dumps(sub_data['keys'])

    existing = PushSubscription.query.filter_by(endpoint=endpoint).first()
    if not existing:
        new_sub = PushSubscription(user_id=current_user.id, endpoint=endpoint, keys=keys)
        db.session.add(new_sub)
        db.session.commit()
        return jsonify({"status": "subscribed", "msg": "New subscription added."})
    return jsonify({"status": "subscribed", "msg": "Already subscribed."})




@app.route('/add_room', methods=['POST'])
@login_required
def add_room():
    room_name = request.form.get('name')

    new_room = Room(
        name=room_name,
        owner_id=current_user.id
    )

    db.session.add(new_room)
    db.session.commit()
    return redirect(url_for('index'))


@app.route('/delete_room/<int:room_id>', methods=['POST'])
@login_required
def delete_room(room_id):
    room = Room.query.get_or_404(room_id)
    if room.owner_id != current_user.id:
        return "Forbidden", 403

    db.session.delete(room)
    db.session.commit()
    return redirect(url_for('index'))



@app.route('/room/<int:room_id>')
@login_required
def view_room(room_id):
    room = Room.query.get_or_404(room_id)
    if room.owner_id != current_user.id:
        return "Access Denied", 403
    return render_template('dashboard.html', room=room)


@app.route('/update_room_settings/<int:room_id>', methods=['POST'])
@login_required
def update_room_settings(room_id):
    room = Room.query.get_or_404(room_id)
    if room.owner_id != current_user.id: return "Forbidden", 403

    room.room_volume = float(request.form.get('volume'))
    room.people_count = int(request.form.get('people'))
    room.co2_threshold = int(request.form.get('threshold'))
    try:
        room.windows_count = int(request.form.get('windows_count'))
    except:
        room.windows_count = 0

    interval = int(request.form.get('interval', 120))

    db.session.commit()

    for dev in room.devices:
        key = f"{dev.mqtt_server}:{dev.mqtt_port}:{dev.mqtt_login}"
        cmd_topic = f"{dev.base_topic}/cmd"
        payload = json.dumps({"interval": interval, "threshold": room.co2_threshold})
        if key in mqtt_clients_pool:
            mqtt_clients_pool[key].publish(cmd_topic, payload, qos=1)
            print(f"📡 Command sent to {dev.serial_number}: {payload}")

    return redirect(url_for('view_room', room_id=room.id))



@app.route('/add_device_to_room/<int:room_id>', methods=['POST'])
@login_required
def add_device_to_room(room_id):
    room = Room.query.get_or_404(room_id)
    if room.owner_id != current_user.id: return "Forbidden", 403

    unique_hash = uuid.uuid4().hex[:8]
    base_topic = f"household/ob611rf/sensor/{unique_hash}"

    new_device = Device(
        serial_number=f"PICO-{unique_hash.upper()}",
        base_topic=base_topic,
        room_id=room.id
    )

    db.session.add(new_device)
    db.session.commit()

    broker_key = f"{new_device.mqtt_server}:{new_device.mqtt_port}:{new_device.mqtt_login}"
    if broker_key in mqtt_clients_pool:
        client = mqtt_clients_pool[broker_key]
        client.subscribe(f"{base_topic}/data")
        client.subscribe(f"{base_topic}/status")
        print(f"✅ Dynamically subscribed to new topic: {base_topic}")

    return redirect(url_for('view_room', room_id=room.id))


@app.route('/delete_device/<int:device_id>', methods=['POST'])
@login_required
def delete_device(device_id):
    device = Device.query.get_or_404(device_id)
    room_id = device.room_id

    room = Room.query.get(room_id)
    if room.owner_id != current_user.id:
        return "Forbidden", 403

    db.session.delete(device)
    db.session.commit()

    update_mqtt_subscriptions()

    return redirect(url_for('view_room', room_id=room_id))


@app.route('/api/room_data/<int:room_id>')
@login_required
def get_room_data(room_id):
    room = Room.query.get_or_404(room_id)

    co2_vals, pm1_vals, pm25_vals, pm10_vals, iaq_vals = [], [], [], [], []
    weather_data = {}
    is_online = False

    devices_info = []

    for dev in room.devices:
        cache = devices_data_cache.get(dev.id, {})
        status = cache.get("status", "offline")
        if status == "online": is_online = True

        devices_info.append({
            "id": dev.id,
            "serial": dev.serial_number,
            "status": status
        })

        raw = cache.get("raw_data", {})
        if "openweather_data" in cache and not weather_data:
            weather_data = cache["openweather_data"]

        if "co2" in raw: co2_vals.append(raw["co2"])
        if "pm1_0" in raw: pm1_vals.append(raw["pm1_0"])
        if "pm2_5" in raw: pm25_vals.append(raw["pm2_5"])
        if "pm10" in raw: pm10_vals.append(raw["pm10"])
        if "iaq" in raw: iaq_vals.append(raw["iaq"])

    aggregated_raw = {}
    if co2_vals: aggregated_raw["co2"] = sum(co2_vals) / len(co2_vals)
    if iaq_vals: aggregated_raw["iaq"] = sum(iaq_vals) / len(iaq_vals)
    if pm1_vals: aggregated_raw["pm1_0"] = max(pm1_vals)
    if pm25_vals: aggregated_raw["pm2_5"] = max(pm25_vals)
    if pm10_vals: aggregated_raw["pm10"] = max(pm10_vals)

    prediction = calculate_prediction(room, aggregated_raw.get("co2"), weather_data)

    return jsonify({
        "data": {
            "status": "online" if is_online else "offline",
            "raw_data": aggregated_raw,
            "openweather_data": weather_data
        },
        "devices" : devices_info,
        "prediction": prediction,
        "config": {
            "threshold": room.co2_threshold,
            "windows_open": (room.windows_count > 0)
        }
    })


@app.route('/api/room_history/<int:room_id>')
@login_required
def get_room_history(room_id):
    room = Room.query.get_or_404(room_id)
    if not room.devices: return jsonify({})

    main_device = room.devices[0]
    cutoff = datetime.utcnow() - timedelta(hours=24)
    measurements = Measurement.query.filter_by(device_id=main_device.id) \
        .filter(Measurement.timestamp > cutoff) \
        .order_by(Measurement.timestamp.asc()).all()

    def extract(attr):
        return [[m.timestamp.timestamp() * 1000, getattr(m, attr)] for m in measurements if getattr(m, attr) is not None]

    return jsonify({
        "co2": extract("co2"),
        "pm1_0": extract("pm1_0"),
        "pm2_5": extract("pm2_5"),
        "pm10": extract("pm10"),
        "ow_pm2_5": extract("ow_pm2_5"),
        "ow_pm10": extract("ow_pm10"),
        "iaq": extract("iaq"),
        "aqi": extract("aqi")
    })

if __name__ == '__main__':
    from sqlalchemy.exc import OperationalError

    with app.app_context():
        for i in range(10):
            try:
                db.create_all()
                print("✅ Database is ready (Tables are OK.)")
                break
            except OperationalError:
                time.sleep(3)
    thread = threading.Thread(target=start_mqtt_background)
    thread.daemon = True
    thread.start()
    app.run(host='0.0.0.0', port=5000, debug=True)