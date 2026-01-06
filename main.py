# main.py
import os
import json
import threading
from contextlib import asynccontextmanager
from dotenv import load_dotenv
from fastapi import FastAPI, Request, Form, Depends, Response
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from fastapi.staticfiles import StaticFiles
from sqlalchemy.orm import Session
from influxdb_client import InfluxDBClient
from typing import List, Dict
from fastapi.responses import JSONResponse

# Загружаем зависимости пользователя
from database import SessionLocal
from models import User
from auth import verify_password, get_password_hash

# MQTT и InfluxDB
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient
from influxdb_client.client.write_api import SYNCHRONOUS

# ==========================
# Настройка
# ==========================
load_dotenv()

MQTT_BROKER = os.getenv("MQTT_BROKER")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))
MQTT_TOPIC = os.getenv("MQTT_TOPIC")

INFLUXDB_URL = os.getenv("INFLUXDB_URL")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET")

# Проверка .env
required = ["MQTT_BROKER", "MQTT_TOPIC", "INFLUXDB_URL", "INFLUXDB_TOKEN", "INFLUXDB_ORG", "INFLUXDB_BUCKET"]
for var in required:
    if not os.getenv(var):
        raise ValueError(f"Отсутствует переменная в .env: {var}")

# Глобальные объекты
mqtt_client = None
influx_write_api = None
shutdown_event = threading.Event()

# ==========================
# MQTT
# ==========================
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("✅ Подключён к MQTT")
        client.subscribe(MQTT_TOPIC)
        print(f"Подписка на: {MQTT_TOPIC}")
    else:
        print(f"❌ MQTT ошибка: {rc}")

def on_message(client, userdata, msg):
    global influx_write_api
    try:
        data = json.loads(msg.payload.decode())
        print(f"📥 Получено: {data}")

        pm1 = float(data.get("pm1_0", 0))
        pm25 = float(data.get("pm2_5", 0))
        pm10 = float(data.get("pm10", 0))

        from influxdb_client import Point
        point = Point("dust_sensor") \
            .tag("sensor", "esp32") \
            .field("pm1", pm1) \
            .field("pm25", pm25) \
            .field("pm10", pm10)

        influx_write_api.write(bucket=INFLUXDB_BUCKET, org=INFLUXDB_ORG, record=point)
        print("💾 Сохранено в InfluxDB")
    except Exception as e:
        print(f"⚠️ Ошибка: {e}")
        print(f"  Payload: {msg.payload}")

def start_mqtt():
    """Запускает MQTT и возвращает управление сразу"""
    global mqtt_client
    try:
        mqtt_client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION1,
            protocol=mqtt.MQTTv311
        )
        mqtt_client.on_connect = on_connect
        mqtt_client.on_message = on_message
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        mqtt_client.loop_start()
        print("✅ MQTT запущен")
    except Exception as e:
        print(f"⚠️ Ошибка MQTT: {e}")

# ==========================
# Lifespan (новый способ)
# ==========================
influx_query_api = None  # будет установлен в lifespan
@asynccontextmanager
async def lifespan(app: FastAPI):
    global influx_query_api, influx_write_api

    # InfluxDB
    try:
        influx_client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)
        influx_write_api = influx_client.write_api(write_options=SYNCHRONOUS)
        influx_query_api = influx_client.query_api()
        influx_client.ready()
        print("✅ InfluxDB готов")
    except Exception as e:
        print(f"⚠️ InfluxDB: {e}")
        influx_write_api = None
        influx_query_api = None

    # Запуск MQTT (НЕ БЛОКИРУЮЩИЙ!)
    import threading
    mqtt_thread = threading.Thread(target=start_mqtt, daemon=True)
    mqtt_thread.start()

    yield  # ← Теперь сервер запустится!

    # Завершение
    if mqtt_client:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()
    if 'influx_client' in locals():
        influx_client.close()
    print("🔚 Остановка сервисов")
# ==========================
# FastAPI App
# ==========================
app = FastAPI(lifespan=lifespan)

templates = Jinja2Templates(directory="templates")
app.mount("/static", StaticFiles(directory="static"), name="static")

# --- Ваши маршруты (аутентификация и т.д.) ---
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

def get_current_user(request: Request):
    return request.cookies.get("username")

# Главная страница
@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    username = get_current_user(request)
    return templates.TemplateResponse("index.html", {"request": request, "username": username})


# Страница входа
@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    if get_current_user(request):
        return RedirectResponse(url="/")
    return templates.TemplateResponse("login.html", {"request": request})


@app.post("/login", response_class=HTMLResponse)
async def login(
        request: Request,
        username: str = Form(...),
        password: str = Form(...),
        db: Session = Depends(get_db)
):
    user = db.query(User).filter(User.username == username).first()
    if not user or not verify_password(password, user.hashed_password):
        return templates.TemplateResponse(
            "login.html",
            {"request": request, "error": "Неверный логин или пароль"},
            status_code=401
        )
    response = RedirectResponse(url="/", status_code=303)
    response.set_cookie(
        key="username",
        value=username,
        httponly=True,
        max_age=3600,
        secure=False,
        samesite="lax"
    )
    return response


# 🔹 Страница регистрации
@app.get("/register", response_class=HTMLResponse)
async def register_page(request: Request):
    if get_current_user(request):
        return RedirectResponse(url="/")
    return templates.TemplateResponse("register.html", {"request": request})


@app.post("/register", response_class=HTMLResponse)
async def register(
        request: Request,
        username: str = Form(...),
        password: str = Form(...),
        password_confirm: str = Form(...),
        db: Session = Depends(get_db)
):
    if password != password_confirm:
        return templates.TemplateResponse(
            "register.html",
            {"request": request, "error": "Пароли не совпадают"},
            status_code=400
        )

    if len(password) < 4:
        return templates.TemplateResponse(
            "register.html",
            {"request": request, "error": "Пароль должен быть не короче 4 символов"},
            status_code=400
        )

    existing = db.query(User).filter(User.username == username).first()
    if existing:
        return templates.TemplateResponse(
            "register.html",
            {"request": request, "error": "Пользователь с таким логином уже существует"},
            status_code=400
        )

    # Создаём нового пользователя
    hashed = get_password_hash(password)
    new_user = User(username=username, hashed_password=hashed)
    db.add(new_user)
    db.commit()

    # Автоматически входим после регистрации
    response = RedirectResponse(url="/", status_code=303)
    response.set_cookie(
        key="username",
        value=username,
        httponly=True,
        max_age=3600,
        secure=False,
        samesite="lax"
    )
    return response


# 🔹 Страница профиля
@app.get("/profile", response_class=HTMLResponse)
async def profile(request: Request):
    username = get_current_user(request)
    if not username:
        return RedirectResponse(url="/login")
    return templates.TemplateResponse("profile.html", {"request": request, "username": username})


# Выход из аккаунта
@app.get("/logout", response_class=HTMLResponse)
async def logout(request: Request):
    response = RedirectResponse(url="/", status_code=303)
    response.delete_cookie("username", secure=False, samesite="lax")
    return response


# Удаление аккаунта
@app.post("/profile/delete", response_class=HTMLResponse)
async def delete_account(
        request: Request,
        db: Session = Depends(get_db)
):
    username = get_current_user(request)
    if not username:
        return RedirectResponse(url="/login", status_code=303)

    # Удаляем пользователя из БД
    user = db.query(User).filter(User.username == username).first()
    if user:
        db.delete(user)
        db.commit()

    # Выход из системы
    response = RedirectResponse(url="/", status_code=303)
    response.delete_cookie("username")
    return response

# === НОВЫЙ ЭНДПОИНТ: получение данных для графиков ===
@app.get("/api/sensor-data")
async def get_sensor_data(range: str = "1h"):
    """
    Возвращает JSON с данными за указанный период:
    range: 1m, 5m, 15m, 1h, 6h, 1d, 7d
    """
    # Преобразуем короткие метки в Flux-время
    range_map = {
        "1m": "-1m",
        "5m": "-5m",
        "15m": "-15m",
        "1h": "-1h",
        "6h": "-6h",
        "1d": "-1d",
        "7d": "-7d",
    }
    flux_range = range_map.get(range, "-1h")

    flux_query = f'''
    from(bucket: "{INFLUXDB_BUCKET}")
      |> range(start: {flux_range})
      |> filter(fn: (r) => r._measurement == "dust_sensor")
      |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
      |> sort(columns: ["_time"])
    '''

    try:
        tables = influx_query_api.query(flux_query)
        results = []
        for table in tables:
            for record in table.records:
                results.append({
                    "time": record.get_time().isoformat(),
                    "pm1": record.values.get("pm1", 0),
                    "pm25": record.values.get("pm25", 0),
                    "pm10": record.values.get("pm10", 0),
                })
        return results
    except Exception as e:
        print(f"Ошибка запроса к InfluxDB: {e}")
        return []


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)