from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from datetime import datetime
from passlib.context import CryptContext
import pyotp
import asyncio
import secrets
import sqlite3
import uvicorn
from function import analyze_measurements,  get_last_n_measurements, get_last_temperature_humidity, calculate_heat_index, calculate_dew_point, linear_regression_predict

app = FastAPI(title="Умнейшая система контроля теплицы")
DB_Path = "greenhouse.db"

def init_db():
    conn=sqlite3.connect(DB_Path)
    cursor=conn.cursor()

    cursor.execute('''
                CREATE TABLE IF NOT EXISTS sensors(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                type TEXT NOT NULL,
                location TEXT,
                is_active BOOLEAN DEFAULT 1  
                    )
''')
    cursor.execute('''
                CREATE TABLE IF NOT EXISTS measurements(
                   id INTEGER PRIMARY KEY AUTOINCREMENT,
                   sensor_id INTEGER NOT NULL,
                   value REAL NOT NULL,
                   timestamp TIMESTAMP NOT NULL
                    )
                   ''')
    cursor.execute('''
CREATE TABLE IF NOT EXISTS alerts(
                   id INTEGER PRIMARY KEY AUTOINCREMENT,
                   sensor_id INTEGER NOT NULL,
                   message TEXT NOT NULL,
                   severity TEXT NOT NULL,
                   is_solved BOOLEAN DEFAULT 0,
                   timestamp TIMESTAMP NOT NULL
                   )
                   ''')
    cursor.execute('''
CREATE TABLE IF NOT EXISTS users(
                   id INTEGER PRIMARY KEY AUTOINCREMENT,
                   email TEXT UNIQUE NOT NULL,
                   password TEXT NOT NULL,
                   totp_secret TEXT NOT NULL,
                   created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                   )
''')
    try:
        cursor.execute('ALTER TABLE measurements ADD COLUMN is_aggregated INTEGER DEFAULT 0')
        print("✅ Добавлено поле is_aggregated")
    except sqlite3.OperationalError:
        pass  
    
    cursor.execute("SELECT COUNT(*) FROM sensors WHERE name='test'")
    if cursor.fetchone()[0]==0:
        cursor.execute('''
INSERT INTO sensors (name, type, location)
                       VALUES (?, ?, ?)
''', ('test', 'temperature', 'центр теплицы'))
    cursor.execute("SELECT COUNT(*) FROM sensors WHERE type='humidity'")
    if cursor.fetchone()[0]==0:
        cursor.execute('''
    INSERT INTO sensors (name, type, location)
                VALUES (?,?,?)
''', ('test', 'humidity', 'центр теплицы'))
    conn.commit()
    conn.close()
    print('DB have been inicialisated')

init_db()

class ConnectionManager:
    def __init__(self):
        self.active_connection=[]

    async def connect(self, websocket:WebSocket):
        await websocket.accept()
        self.active_connection.append(websocket)
        print("Клиент подключен")
    
    def disconnect(self, websocket:WebSocket):
        self.active_connection.remove(websocket)
        print("Клиент отключен")

    async def send_message(self, message:dict, websocket: WebSocket):
        await websocket.send_json(message)
    
    async def broadcast(self, message: dict):
        for con in self.active_connection:
            try:
                await con.send_json(message)
            except:
                pass

ws_manager=ConnectionManager()

class Measurements(BaseModel):
    sensor_id:int
    value:float
    timestamp: datetime 

class MeasurementsResponse(BaseModel):
    id:int
    sensor_id:int
    value:float
    timestamp: datetime

class UserRegister(BaseModel):
    email: str
    password: str

class UserLogin(BaseModel):
    email: str
    password: str
    otp_code: str

def get_current_user_id(request: Request) -> int | None:
    
    # Извлекает user_id из параметров URL 
    user_id = request.query_params.get('user_id')
    if user_id and user_id.isdigit():
        return int(user_id)
    return None

def verify_user_exists(user_id: int) -> bool:
    #Проверяет, существует ли пользователь 
    conn = sqlite3.connect(DB_Path)
    cursor = conn.cursor()
    cursor.execute('SELECT id FROM users WHERE id = ?', (user_id,))
    exists = cursor.fetchone() is not None
    conn.close()
    return exists

app.mount("/static", StaticFiles(directory="..//frontend"),  name="frontend")

@app.get("/register")
async def root():
    with open("..//frontend/register.html", "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())

@app.get("/")
async def root():
    with open("..\\frontend\login.html", "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())

@app.get("/dashboard")
async def dashboard(request: Request, user_id: int = Query(None)):
    auth_user_id = get_current_user_id(request) or user_id
    
    if not auth_user_id or not verify_user_exists(auth_user_id):
        return HTMLResponse(content="""
        <html><body><script>window.location.href='/';</script></body></html>
        """)
    
    with open("../frontend/index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await ws_manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)


@app.post("/api/measurements")
async def add_measurements(meas: Measurements):
    conn = None
    try:
        conn = sqlite3.connect(DB_Path, timeout=10)
        cursor = conn.cursor()
        
        timestamp = meas.timestamp or datetime.now()
        
        cursor.execute('''
            INSERT INTO measurements (sensor_id, value, timestamp)
            VALUES (?, ?, ?)
        ''', (meas.sensor_id, meas.value, timestamp))
        
        measurement_id = cursor.lastrowid
        conn.commit()
        
        # Запускаем анализ в фоне
        asyncio.create_task(
            analyze_measurements(measurement_id, meas.sensor_id, meas.value, ws_manager)
        )
        
        await ws_manager.broadcast({
            "type":"new_measurement",
            "data":{
                "id":measurement_id,
                "sensor_id":meas.sensor_id,
                "value":meas.value,
                "timestamp":timestamp.isoformat()
            }
        })
        return {"status": "OK", "id": measurement_id}
    
    except Exception as e:
        print(f"Ошибка: {e}")
        return {"error": str(e)}, 500
    
    finally:
        if conn:
            conn.close()

@app.get("/api/measurements")
async def get_measurements(
    request: Request,
    sensor_id: int,
    limit: int = 100,
    user_id: int = Query(None)  
):
    # Проверка авторизации
    auth_user_id = get_current_user_id(request) or user_id
    if not auth_user_id or not verify_user_exists(auth_user_id):
        return {"error": "Unauthorized"}, 401
    
    conn = sqlite3.connect(DB_Path)
    cursor = conn.cursor()
    cursor.execute('''
        SELECT id, sensor_id, value, timestamp FROM measurements 
        WHERE sensor_id = ? 
        ORDER BY timestamp DESC 
        LIMIT ?
    ''', (sensor_id, limit))
    rows = cursor.fetchall()
    conn.close()
    return [
        {
            "id": row[0],
            "sensor_id": row[1],
            "value": row[2],
            "timestamp": row[3]
        }
        for row in rows
    ]

def aggregate_old_data():
    """Сжимает измерения старше 14 дней в средние значения по дням"""
    conn = sqlite3.connect(DB_Path)
    cursor = conn.cursor()
    
    
    cursor.execute('''
        SELECT DISTINCT DATE(timestamp) as day
        FROM measurements
        WHERE is_aggregated = 0 
        AND timestamp < datetime('now', '-14 days')
        ORDER BY day
    ''')
    
    days = cursor.fetchall()
    
    aggregated_count = 0
    
    for (day,) in days:
        
        cursor.execute('''
            SELECT 
                sensor_id,
                AVG(value) as avg_value,
                COUNT(*) as cnt
            FROM measurements
            WHERE DATE(timestamp) = ? AND is_aggregated = 0
            GROUP BY sensor_id
        ''', (day,))
        
        stats = cursor.fetchall()
        
        
        cursor.execute('''
            DELETE FROM measurements 
            WHERE DATE(timestamp) = ? AND is_aggregated = 0
        ''', (day,))
        
        
        for stat in stats:
            sensor_id, avg_val, cnt = stat
            cursor.execute('''
                INSERT INTO measurements (sensor_id, value, timestamp, is_aggregated)
                VALUES (?, ?, ?, ?)
            ''', (sensor_id, round(avg_val, 2), f"{day} 12:00:00", 1))
            aggregated_count += 1
            print(f"📊 Агрегирован день {day}: датчик {sensor_id}, среднее={avg_val:.1f} ({cnt} записей)")
    
    conn.commit()
    conn.close()
    
    if aggregated_count > 0:
        print(f"🧹 Агрегация завершена: {aggregated_count} записей создано")
    else:
        print("📊 Нет данных для агрегации")

async def schedule_aggregation():

    while True:
        
        aggregate_old_data()
        await asyncio.sleep(24 * 60 * 60) 

@app.post("/auth/login")
async def login(user: UserLogin):
    conn=sqlite3.connect(DB_Path)
    cursor=conn.cursor()
    cursor.execute('''
SELECT id, password, totp_secret FROM users WHERE email=?
''',(user.email,))
    row=cursor.fetchone()
    conn.close()

    if not row:
        return{"error":"Invalid credentials"}, 401
    user_id, password_hash, totp_secret=row

    if not verify_password(user.password, password_hash):
        return{"error":"Invalid credentials"}, 401
    
    if not verify_totp(totp_secret, user.otp_code):
        return{"error":"Invalid credentials"}, 401
    
    return {
        "message":"login successful",
        "user_id":user_id,
        "email":user.email
    }

@app.post("/auth/register")
async def register(user: UserRegister):
    conn=sqlite3.connect(DB_Path)
    cursor=conn.cursor()

    cursor.execute('''
SELECT id FROM users WHERE email=?
''',(user.email,))
    if cursor.fetchone():
        conn.close()
        return {"error":"Email already exist"}
    password=hash_password(user.password)
    secret=generate_totp()
    cursor.execute('''
                   INSERT INTO users (email, password, totp_secret)
                   VALUES (?,?,?)''',(user.email, password, secret))
    user_id=cursor.lastrowid
    conn.commit()
    conn.close()
    return {
        "message":"User registered",
        "user_id": user_id,
        "totp_secret": secret,
        "insruction": "Add this totp_secret to Google Authenticator"
    }

@app.get("/api/sensors")
async def get_sensors(request: Request):
    auth_user_id = get_current_user_id(request)
    if not auth_user_id or not verify_user_exists(auth_user_id):
        return {"error": "Unauthorized"}, 401
    
    conn = sqlite3.connect(DB_Path)
    cursor = conn.cursor()
    cursor.execute('SELECT id, name, type, location, is_active FROM sensors')
    rows = cursor.fetchall()
    conn.close()
    return [
        {
            "id": row[0],
            "name": row[1],
            "type": row[2],
            "location": row[3],
            "is_active": bool(row[4])
        }
        for row in rows
    ]


@app.get("/api/users")
async def get_users(request: Request):
    auth_user_id = get_current_user_id(request)
    if not auth_user_id or not verify_user_exists(auth_user_id):
        return {"error": "Unauthorized"}, 401
    
    conn = sqlite3.connect(DB_Path)
    cursor = conn.cursor()
    cursor.execute('SELECT id, email, created_at FROM users')  # не показываем пароли!
    rows = cursor.fetchall()
    conn.close()
    return [
        {
            "id": row[0],
            "email": row[1],
            "created_at": row[2]
        }
        for row in rows
    ]

@app.get("/api/alerts")
async def get_alerts(request: Request):
    auth_user_id = get_current_user_id(request)
    if not auth_user_id or not verify_user_exists(auth_user_id):
        return {"error": "Unauthorized"}, 401
    
    conn = sqlite3.connect(DB_Path)
    cursor = conn.cursor()
    cursor.execute('''
        SELECT id, sensor_id, message, severity, is_solved, timestamp 
        FROM alerts 
        WHERE is_solved=0           
        ORDER BY id DESC 
    ''')
    rows = cursor.fetchall()
    conn.close()
    return [
        {
            "id": row[0],
            "sensor_id": row[1],
            "message": row[2],
            "severity": row[3],
            "is_solved": bool(row[4]),
            "timestamp": row[5]
        }
        for row in rows
    ]

@app.patch("/api/alerts/{alert_id}/resolve")
async def resolve_alert(alert_id: int, request: Request):
    print(f"🔧 Получен запрос на решение алерта {alert_id}")
    
    
    
    
    conn = sqlite3.connect(DB_Path)
    cursor = conn.cursor()
    
    cursor.execute('''
        UPDATE alerts 
        SET is_solved = 1 
        WHERE id = ? AND is_solved = 0
    ''', (alert_id,))
    
    
    
    if cursor.rowcount == 0:
        conn.close()
        return {"error": "Alert not found or already solved"}, 404
    
    conn.commit()
    conn.close()
    
    
    
    await ws_manager.broadcast({
        "type": "alert_resolved",
        "data": {
            "id": alert_id
        }
    })
    
    return {"message": "Alert resolved successfully"}


@app.get("/api/check_session")
async def check_session(request: Request):
    user_id = get_current_user_id(request)
    if user_id and verify_user_exists(user_id):
        return {"authenticated": True, "user_id": user_id}
    return {"authenticated": False}, 401

@app.get("/api/heat_index")
async def get_heat_index():
    temp, humidity = get_last_temperature_humidity()
    hi = calculate_heat_index(temp, humidity)
    return {"heat_index": hi}

@app.get("/api/prediction")
async def get_prediction():
    # Прогноз температуры (sensor_id=1)
    temp_values = get_last_n_measurements(1, 10)
    temp_list = [row[0] for row in temp_values] if temp_values else []
    temp_pred = linear_regression_predict(temp_list) if len(temp_list) >= 3 else None
    
    # Прогноз влажности (sensor_id=2)
    hum_values = get_last_n_measurements(2, 10)
    hum_list = [row[0] for row in hum_values] if hum_values else []
    hum_pred = linear_regression_predict(hum_list) if len(hum_list) >= 3 else None
    
    return {
        "temperature_prediction": temp_pred,
        "humidity_prediction": hum_pred
    }

@app.get("/api/dew_point")
async def get_dew_point():
    temp, humidity = get_last_temperature_humidity()
    dew = calculate_dew_point(temp, humidity)
    return {"dew_point": dew}

pwd_context=CryptContext(schemes=["sha256_crypt"], deprecated="auto")

def hash_password(password:str)->str:
    return pwd_context.hash(password)

def verify_password(plain: str, password: str) -> bool:
    return pwd_context.verify(plain, password)

def generate_totp()->str:
    return pyotp.random_base32()

def verify_totp(secret:str, code:str)->bool:
    if not secret or not code:
        return False
    return pyotp.TOTP(secret).verify(code)

if __name__ == "__main__":

    aggregate_old_data()
    uvicorn.run(app, host="localhost", port=8080, log_level="info")