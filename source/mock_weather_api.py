"""
Mock OpenWeatherMap API server.
Returns realistic weather data in the exact same JSON format as OpenWeatherMap.
Runs on port 5050 inside Docker.

Endpoint: GET /data/2.5/weather?lat=...&lon=...&appid=...&units=metric
"""

import hashlib
import json
import math
import random
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

CITY_DATA = {
    "Mumbai": {"lat": 19.076, "lon": 72.877, "id": 1275339, "base_temp": 30},
    "Delhi": {"lat": 28.613, "lon": 77.209, "id": 1273294, "base_temp": 25},
    "Bangalore": {"lat": 12.971, "lon": 77.594, "id": 1277333, "base_temp": 24},
    "Hyderabad": {"lat": 17.385, "lon": 78.486, "id": 1269843, "base_temp": 28},
    "Chennai": {"lat": 13.082, "lon": 80.270, "id": 1264527, "base_temp": 32},
    "Pune": {"lat": 18.520, "lon": 73.856, "id": 1259229, "base_temp": 26},
    "Kolkata": {"lat": 22.572, "lon": 88.363, "id": 1275004, "base_temp": 27},
    "Jaipur": {"lat": 26.912, "lon": 75.787, "id": 1269515, "base_temp": 24},
}

WEATHER_CONDITIONS = [
    {"id": 800, "main": "Clear", "description": "clear sky", "icon": "01d"},
    {"id": 801, "main": "Clouds", "description": "few clouds", "icon": "02d"},
    {"id": 802, "main": "Clouds", "description": "scattered clouds", "icon": "03d"},
    {"id": 500, "main": "Rain", "description": "light rain", "icon": "10d"},
    {"id": 501, "main": "Rain", "description": "moderate rain", "icon": "10d"},
    {"id": 200, "main": "Thunderstorm", "description": "thunderstorm with light rain", "icon": "11d"},
    {"id": 721, "main": "Haze", "description": "haze", "icon": "50d"},
    {"id": 741, "main": "Fog", "description": "fog", "icon": "50d"},
]


def _find_nearest_city(lat: float, lon: float) -> tuple[str, dict]:
    """Find the nearest city to the given coordinates."""
    best_city = None
    best_dist = float("inf")
    for city, data in CITY_DATA.items():
        dist = math.sqrt((lat - data["lat"]) ** 2 + (lon - data["lon"]) ** 2)
        if dist < best_dist:
            best_dist = dist
            best_city = city
    return best_city, CITY_DATA[best_city]


def _generate_weather(city: str, city_data: dict) -> dict:
    """Generate realistic weather data in OpenWeatherMap JSON format."""
    # Use hour-based seed for consistency within the same hour
    hour_seed = int(datetime.now().strftime("%Y%m%d%H"))
    city_hash = int(hashlib.md5(city.encode()).hexdigest()[:8], 16)
    random.seed(hour_seed + city_hash)

    base_temp = city_data["base_temp"]
    # Add some variation based on time of day
    hour = datetime.now().hour
    temp_offset = -3 if hour < 8 else (2 if 12 <= hour <= 16 else -1)
    temp = round(base_temp + temp_offset + random.uniform(-3, 3), 2)
    feels_like = round(temp + random.uniform(-2, 4), 2)

    weather = random.choice(WEATHER_CONDITIONS)
    humidity = random.randint(40, 95)
    pressure = random.randint(1005, 1025)
    wind_speed = round(random.uniform(1, 12), 2)
    wind_deg = random.randint(0, 360)
    visibility = random.randint(3000, 10000)
    clouds = random.randint(0, 100)

    response = {
        "coord": {"lon": city_data["lon"], "lat": city_data["lat"]},
        "weather": [weather],
        "base": "stations",
        "main": {
            "temp": temp,
            "feels_like": feels_like,
            "temp_min": round(temp - random.uniform(1, 3), 2),
            "temp_max": round(temp + random.uniform(1, 3), 2),
            "pressure": pressure,
            "humidity": humidity,
            "sea_level": pressure,
            "grnd_level": pressure - random.randint(0, 10),
        },
        "visibility": visibility,
        "wind": {
            "speed": wind_speed,
            "deg": wind_deg,
            "gust": round(wind_speed + random.uniform(1, 5), 2),
        },
        "clouds": {"all": clouds},
        "dt": int(time.time()),
        "sys": {
            "type": 2,
            "id": random.randint(1000, 9999),
            "country": "IN",
            "sunrise": int(time.time()) - 3600 * 6,
            "sunset": int(time.time()) + 3600 * 6,
        },
        "timezone": 19800,  # IST = UTC+5:30
        "id": city_data["id"],
        "name": city,
        "cod": 200,
    }

    # Add rain data sometimes
    if weather["main"] == "Rain":
        response["rain"] = {"1h": round(random.uniform(0.5, 15), 2)}

    return response


class WeatherAPIHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)

        # Simulate some network latency
        time.sleep(random.uniform(0.05, 0.2))

        if parsed.path == "/data/2.5/weather":
            lat = float(params.get("lat", [0])[0])
            lon = float(params.get("lon", [0])[0])
            appid = params.get("appid", [""])[0]

            # Check API key (accept any non-empty key)
            if not appid:
                self.send_response(401)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({
                    "cod": 401,
                    "message": "Invalid API key"
                }).encode())
                return

            city, city_data = _find_nearest_city(lat, lon)
            weather = _generate_weather(city, city_data)

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(weather).encode())

        elif parsed.path == "/health":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"status": "ok"}).encode())

        else:
            self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"cod": "404", "message": "not found"}).encode())

    def log_message(self, format, *args):
        print(f"[MockWeatherAPI] {args[0]}")


def main():
    port = 5050
    server = HTTPServer(("0.0.0.0", port), WeatherAPIHandler)
    print(f"Mock OpenWeatherMap API running on port {port}")
    print(f"  GET /data/2.5/weather?lat=...&lon=...&appid=mock_key&units=metric")
    print(f"  GET /health")
    server.serve_forever()


if __name__ == "__main__":
    main()
