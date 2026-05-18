import sqlite3
from datetime import datetime, timedelta
import math
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

DB_Path = "greenhouse.db"

_executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="GreenhouseWorker")

def get_last_n_measurements(sensor_id, n, hours=None):
    """Получает последние n измерений для датчика"""
    conn = sqlite3.connect(DB_Path, timeout=10)
    cursor = conn.cursor()
    
    if hours:
        cursor.execute('''
            SELECT value, timestamp FROM measurements 
            WHERE sensor_id = ? AND timestamp > datetime('now', ?)
            ORDER BY timestamp DESC
            LIMIT ?
        ''', (sensor_id, f'-{hours} hours', n))
    else:
        cursor.execute('''
            SELECT value, timestamp FROM measurements 
            WHERE sensor_id = ? 
            ORDER BY timestamp DESC
            LIMIT ?
        ''', (sensor_id, n))
    
    rows = cursor.fetchall()
    conn.close()
    return rows

def get_average(sensor_id, hours):
    rows = get_last_n_measurements(sensor_id, 1000, hours)
    if not rows:
        return None
    values = [row[0] for row in rows]
    return round(sum(values) / len(values), 1)

def get_last_temperature_humidity():
    conn = sqlite3.connect(DB_Path, timeout=10)
    cursor = conn.cursor()
    
    cursor.execute('''
        SELECT value FROM measurements WHERE sensor_id = 1 ORDER BY timestamp DESC LIMIT 1
    ''')
    temp_row = cursor.fetchone()
    
    cursor.execute('''
        SELECT value FROM measurements WHERE sensor_id = 2 ORDER BY timestamp DESC LIMIT 1
    ''')
    hum_row = cursor.fetchone()
    
    conn.close()
    return (temp_row[0] if temp_row else 20.0), (hum_row[0] if hum_row else 60.0)

def calculate_heat_index(temp, humidity):
    
    if temp < 20:
        return temp
    
    hi = temp + 0.05 * humidity * (temp - 20) / 10
    return round(hi, 1)

def calculate_dew_point(temp, humidity):
    a = 17.27
    b = 237.7
    
    alpha = math.log(humidity / 100) + (a * temp) / (b + temp)
    td = (b * alpha) / (a - alpha)
    return round(td, 1)

def linear_regression_predict(values):
    
    n = len(values)
    if n < 3:
        return None
    
    # Метод наименьших квадратов
    x_sum = sum(range(n))
    y_sum = sum(values)
    xy_sum = sum(i * val for i, val in enumerate(values))
    x2_sum = sum(i**2 for i in range(n))
    
    if n * x2_sum - x_sum**2 != 0:
        slope = (n * xy_sum - x_sum * y_sum) / (n * x2_sum - x_sum**2)
        
        next_val = values[-1] + slope
        return round(next_val, 1)
    return None

def check_changing_rate(measurements):
    
    if len(measurements) < 2:
        return 0
    
    first = measurements[-1]  
    last = measurements[0]     
    
    
    rate = abs(last - first)
    return round(rate, 1)



def insert_alert_sync(sensor_id: int, message: str, severity: str):
    
    conn = None
    try:
        conn = sqlite3.connect(DB_Path, timeout=10)
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO alerts (sensor_id, message, severity, timestamp)
            VALUES (?, ?, ?, ?)
        ''', (sensor_id, message, severity, datetime.now()))
        conn.commit()
        print(f"[{threading.current_thread().name}] ⚠️ {message}")
        return cursor.lastrowid
    except Exception as e:
        print(f"Ошибка при сохранении алерта: {e}")
        return None
    finally:
        if conn:
            conn.close()


def analyze_sync(measurement_id: int, sensor_id: int, value: float):
    print(f"[{threading.current_thread().name}] Анализ #{measurement_id}, sensor={sensor_id}, value={value}")
    
    # ========== 1. ПРОВЕРКА ГРАНИЦ ==========
    if sensor_id == 1:  # temperature
        if value > 29:
            insert_alert_sync(sensor_id, f"🔴 КРИТИЧНО! Температура {value}°C! Срочно проветрите!", 'critical')
        elif value > 28:
            insert_alert_sync(sensor_id, f" Высокая температура! {value}°C", 'warning')
        elif value < 19:
            insert_alert_sync(sensor_id, f" Низкая температура! {value}°C", 'warning')
        elif value < 18:
            insert_alert_sync(sensor_id, f"🔴 КРИТИЧНО! Низкая температура {value}°C! Включите обогрев!", 'critical')
    
    if sensor_id == 2:  # humidity
        if value > 80:
            insert_alert_sync(sensor_id, f"🔴 КРИТИЧНО! Высокая влажность {value}%! Включите осушитель!", 'critical')
        elif value > 75:
            insert_alert_sync(sensor_id, f" Повышенная влажность {value}%", 'warning')
        elif value < 55:
            insert_alert_sync(sensor_id, f" Низкая влажность {value}%! Включите увлажнитель!", 'warning')
        elif value < 50:
            insert_alert_sync(sensor_id, f"🔴 КРИТИЧНО! Экстремально низкая влажность {value}%!", 'critical')
    
    # ========== 2. АНАЛИЗ ТРЕНДА (только для температуры) ==========
    if sensor_id == 1:
        conn = None
        try:
            conn = sqlite3.connect(DB_Path, timeout=10)
            cursor = conn.cursor()
            cursor.execute('''
                SELECT value FROM measurements 
                WHERE sensor_id = 1 
                ORDER BY timestamp DESC 
                LIMIT 6
            ''')
            rows = cursor.fetchall()
            
            if len(rows) >= 4:
                values = [row[0] for row in rows]
                v_new, v2, v3, v_old = values[0], values[1], values[2], values[3]
                
                if v_old < v3 < v2 < v_new:
                    trend_alert = f' Устойчивое повышение температуры (+{round(v_new - v_old, 1)}°C за 3 измерения)'
                    cursor.execute('''
                        INSERT INTO alerts (sensor_id, message, severity, timestamp)
                        VALUES (?, ?, ?, ?)
                    ''', (sensor_id, trend_alert, 'warning', datetime.now()))
                    conn.commit()
                    print(f"[{threading.current_thread().name}]  {trend_alert}")
                
                elif v_old > v3 > v2 > v_new:
                    trend_alert = f' Устойчивое понижение температуры ({round(v_old - v_new, 1)}°C за 3 измерения)'
                    cursor.execute('''
                        INSERT INTO alerts (sensor_id, message, severity, timestamp)
                        VALUES (?, ?, ?, ?)
                    ''', (sensor_id, trend_alert, 'warning', datetime.now()))
                    conn.commit()
                    print(f"[{threading.current_thread().name}]  {trend_alert}")
            
            if len(rows) >= 6:
                recent = [row[0] for row in rows[:6]]
                rate = abs(recent[0] - recent[5]) / 5
                if rate > 2.5:
                    rate_alert = f" БЫСТРОЕ изменение температуры! {round(rate, 1)}°C за последние 5 измерений"
                    cursor.execute('''
                        INSERT INTO alerts (sensor_id, message, severity, timestamp)
                        VALUES (?, ?, ?, ?)
                    ''', (sensor_id, rate_alert, 'warning', datetime.now()))
                    conn.commit()
                    print(f"[{threading.current_thread().name}]  {rate_alert}")
                    
        except Exception as e:
            print(f"Ошибка при анализе тренда: {e}")
        finally:
            if conn:
                conn.close()
    
    # вычисления для показателей
    try:
        temp, humidity = get_last_temperature_humidity()
        
        # Индекс жары
        heat_idx = calculate_heat_index(temp, humidity)
        print(f"[{threading.current_thread().name}] 📊 Индекс жары: {temp}°C + {humidity}% → {heat_idx}°C")
        
        if heat_idx > 30:
            insert_alert_sync(0, f" Индекс жары {heat_idx}°C! Опасно для растений!", 'critical')
        elif heat_idx > 28:
            insert_alert_sync(0, f" Высокий индекс жары: {heat_idx}°C", 'warning')
        
        # Точка росы
        dew_point = calculate_dew_point(temp, humidity)
        print(f"[{threading.current_thread().name}]  Точка росы: {dew_point}°C")
        
        if temp - dew_point < 3:
            insert_alert_sync(0, f" Высокий риск конденсата! Температура близка к точке росы ({dew_point}°C)", 'warning')
        
        # Прогноз
        recent_temps = get_last_n_measurements(1, 10)
        if len(recent_temps) >= 5:
            temp_values = [row[0] for row in recent_temps]
            prediction = linear_regression_predict(temp_values)
            if prediction:
                print(f"[{threading.current_thread().name}]  Прогноз: {prediction}°C")
                
                if prediction > 28:
                    insert_alert_sync(0, f" Прогноз: температура может подняться до {prediction}°C!", 'warning')
                elif prediction < 18:
                    insert_alert_sync(0, f" Прогноз: температура может опуститься до {prediction}°C!", 'warning')
        
        # Сравнение со средним за сутки
        avg_temp_24h = get_average(1, 24)
        if avg_temp_24h and abs(temp - avg_temp_24h) > 8:
            insert_alert_sync(0, f" Аномалия! Текущая температура ({temp}°C) сильно отличается от средней за сутки ({avg_temp_24h}°C)", 'warning')
        
        avg_hum_24h = get_average(2, 24)
        if avg_hum_24h and abs(humidity - avg_hum_24h) > 25:
            insert_alert_sync(0, f" Аномалия! Влажность ({humidity}%) сильно отличается от средней за сутки ({avg_hum_24h}%)", 'warning')
            
    except Exception as e:
        print(f"Ошибка при связанных вычислениях: {e}")

async def analyze_measurements(measurement_id: int, sensor_id: int, value: float, ws_manager=None):
    
    loop = asyncio.get_running_loop()
    
    # запускаем анализ в отдельном потоке
    result = await loop.run_in_executor(_executor, analyze_sync, measurement_id, sensor_id, value)
    
    
    if result and ws_manager:
        await ws_manager.broadcast({
            "type": "new_alert",
            "data": {
                "message": result,
                "severity": "warning"  
            }
        })
    
    return result