import os
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
ADMIN_ID = int(os.getenv("ADMIN_ID", "123456789"))

TELEGRAM_API_ID = int(os.getenv("TELEGRAM_API_ID", "0"))
TELEGRAM_API_HASH = os.getenv("TELEGRAM_API_HASH", "")
PARSE_INTERVAL = int(os.getenv("PARSE_INTERVAL", "6"))

DGIS_API_KEY = os.getenv("DGIS_API_KEY", "")
YC_FOLDER_ID = os.getenv("YC_FOLDER_ID", "")
YC_API_KEY = os.getenv("YC_API_KEY", "")

DATA_DIR = os.getenv("DATA_DIR", "data")
DB_PATH = os.path.join(DATA_DIR, "places_bot.db")

DEFAULT_MIN_RATING = 3.0
MAX_RECOMMENDATIONS = 5
CACHE_DURATION = 300

CACHE_MAX_SIZE = 1000
POPULAR_QUERY_THRESHOLD = 10