from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from datetime import datetime
import sqlite3
import uvicorn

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
    
    cursor.execute("SELECT COUNT(*) FROM sensors WHERE name='test'")
    if cursor.fetchone()[0]==0:
        cursor.execute('''
INSERT INTO sensors (name, type, location)
                       VALUES (?, ?, ?)
''', ('test', 'temperature', 'центр теплицы'))
    conn.commit()
    conn.close()
    print('DB have been inicialisated')

init_db()

class Measurements(BaseModel):
    sensor_id:int
    value:float
    timestamp: datetime 

class MeasurementsResponse(BaseModel):
    id:int
    sensor_id:int
    value:float
    timestamp: datetime


app.mount("/static", StaticFiles(directory=".\\frontend"),  name="frontend")
@app.get("/")
async def root():
    with open(".\\frontend\index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())


@app.post("/api/measurements")
async def add_measurements(meas:Measurements):
    conn=sqlite3.connect(DB_Path)
    cursor=conn.cursor()

    cursor.execute('''
INSERT INTO measurements (sensor_id, value, timestamp) VALUES(?,?,?)
                   ''',(meas.sensor_id, meas.value, meas.timestamp))
    measurement_id=cursor.lastrowid
    conn.commit()
    conn.close()
    return {
        "status":"OK",
        "id":measurement_id
    }

@app.get("/api/measurements")
async def get_measurements(sensor_id:int, limit:int=100):
    conn=sqlite3.connect(DB_Path)
    cursor=conn.cursor()
    cursor.execute('''
SELECT id, sensor_id, value, timestamp FROM measurements 
                   WHERE sensor_id=? 
                   ORDER BY timestamp DESC 
                   LIMIT ?
''', (sensor_id, limit))
    rows=cursor.fetchall()
    conn.close()
    return [
        {
            "id":row[0],
            "sensor_id":row[1],
            "value":row[2],
            "timestamp":row[3]
        }
        for row in rows
    ]

@app.get("/api/sensors")
async def get_sensors():
    conn=sqlite3.connect(DB_Path)
    cursor=conn.cursor()
    cursor.execute('''
SELECT * FROM sensors
''')
    for row in cursor.fetchall():
        return { "id": row[0], "name":row[1], "type":row[2], "location": row[3], "is_active":row[4]}




if __name__=="__main__":
    uvicorn.run(app, host="localhost", port=8080, log_level="info")
