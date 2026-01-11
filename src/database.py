import sqlite3
import json
from config import DB_PATH, DEFAULT_MIN_RATING, MAX_RECOMMENDATIONS, CACHE_DURATION
import logging
import time
import os
from contextlib import contextmanager
from datetime import datetime, timedelta
import asyncio
from typing import List, Dict, Optional, Union
logger = logging.getLogger(__name__)

@contextmanager
def get_db_connection():
    conn = None
    retries = 10
    base_delay = 0.1
    try:
        while retries > 0:
            try:
                conn = sqlite3.connect(DB_PATH, timeout=30)
                conn.execute("PRAGMA busy_timeout = 30000")
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA synchronous=NORMAL")
                conn.execute("PRAGMA cache_size=-2000")
                yield conn
                break
            except sqlite3.OperationalError as e:
                if "database is locked" in str(e).lower() and retries > 0:
                    retries -= 1
                    delay = base_delay * (11 - retries)
                    logger.warning(f"База данных заблокирована, повторная попытка через {delay:.2f} секунд... (осталось попыток: {retries})")
                    time.sleep(delay)
                else:
                    logger.error(f"Ошибка базы данных после нескольких попыток: {e}")
                    raise
        else:
            logger.error("Не удалось подключиться к базе данных после нескольких попыток")
            raise sqlite3.OperationalError("Не удалось подключиться к базе данных после нескольких попыток")
    finally:
        if conn:
            try:
                conn.commit()
            except Exception as e:
                logger.error(f"Ошибка commit`а транзакции: {e}")
            finally:
                conn.close()

def init_db():
    db_dir = os.path.dirname(DB_PATH)
    if db_dir and not os.path.exists(db_dir):
        os.makedirs(db_dir, exist_ok=True)
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA synchronous=NORMAL")
        
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            username TEXT,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        ''')
        
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS hotels (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            description TEXT,
            category TEXT NOT NULL,
            address TEXT,
            stars INTEGER DEFAULT 0,
            avg_rating REAL DEFAULT 0,
            reviews_count INTEGER DEFAULT 0,
            source_url TEXT UNIQUE,
            image_url TEXT,
            country TEXT DEFAULT 'Россия',
            city TEXT DEFAULT 'Москва',
            last_updated DATETIME DEFAULT CURRENT_TIMESTAMP,
            source TEXT DEFAULT 'saletur',
            avg_location REAL DEFAULT 0,
            avg_room REAL DEFAULT 0,
            avg_service REAL DEFAULT 0,
            avg_cleanliness REAL DEFAULT 0
        )
        ''')
        
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS reviews (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            hotel_id INTEGER,
            user_id INTEGER,
            author TEXT,
            text TEXT,
            rating REAL CHECK(rating BETWEEN 0 AND 5),
            location REAL CHECK(location BETWEEN 0 AND 5) DEFAULT 0,
            room REAL CHECK(room BETWEEN 0 AND 5) DEFAULT 0,
            service REAL CHECK(service BETWEEN 0 AND 5) DEFAULT 0,
            cleanliness REAL CHECK(cleanliness BETWEEN 0 AND 5) DEFAULT 0,
            date TEXT,
            is_moderated BOOLEAN DEFAULT 0,
            moderation_date DATETIME,
            moderation_reason TEXT,
            source TEXT DEFAULT 'user',
            source_url TEXT,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY(hotel_id) REFERENCES hotels(id)
        )
        ''')
        
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS user_interactions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            hotel_id INTEGER,
            interaction_type TEXT CHECK(interaction_type IN ('viewed', 'liked', 'disliked', 'visited')),
            timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY(user_id) REFERENCES users(user_id),
            FOREIGN KEY(hotel_id) REFERENCES hotels(id)
        )
        ''')
        
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS hotel_tags (
            hotel_id INTEGER,
            tag TEXT,
            source TEXT CHECK(source IN ('user', 'ai', 'admin')),
            confidence REAL DEFAULT 1.0,
            last_updated DATETIME DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (hotel_id, tag),
            FOREIGN KEY(hotel_id) REFERENCES hotels(id)
        )
        ''')
        
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS popular_preferences (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            city TEXT,
            preference_text TEXT NOT NULL,
            preference_count INTEGER DEFAULT 1,
            last_used DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        ''')
        
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_category ON hotels(category)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_rating ON hotels(avg_rating)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_updated ON hotels(last_updated)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_city ON hotels(city)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_country ON hotels(country)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_reviews_hotel ON reviews(hotel_id)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotel_reviews ON hotels(reviews_count)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_reviews_moderated ON reviews(is_moderated)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_reviews_rating ON reviews(rating)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotel_tags ON hotel_tags(tag)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_user_interactions ON user_interactions(user_id, hotel_id)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_popular_preferences ON popular_preferences(city, preference_count)")        
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_avg_rating_desc ON hotels(avg_rating DESC)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_reviews_date ON reviews(date)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_avg_location ON hotels(avg_location)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_avg_room ON hotels(avg_room)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_avg_service ON hotels(avg_service)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_avg_cleanliness ON hotels(avg_cleanliness)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_hotels_stars ON hotels(stars)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_reviews_pending_moderation ON reviews(is_moderated) WHERE is_moderated = 0")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_reviews_date_desc ON reviews(date DESC)")
        
        conn.commit()
        logging.info("База данных успешно инициализирована с обновленной структурой")

def add_user(user_id, username):
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute('''
        INSERT OR IGNORE INTO users (user_id, username) VALUES (?, ?)
        ''', (user_id, username))
        conn.commit()

async def get_all_cities() -> List[str]:
    loop = asyncio.get_running_loop()
    def _get_cities():
        with get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
            SELECT DISTINCT city
            FROM hotels
            WHERE city IS NOT NULL AND city != ''
            ORDER BY
            CASE
                WHEN city IN ('Москва', 'Санкт-Петербург', 'Новосибирск', 'Екатеринбург', 'Казань', 'Сочи') THEN 1
                ELSE 2
            END,
            COUNT(*) OVER (PARTITION BY city) DESC,
            city
            LIMIT 20
            """)
            return [row[0] for row in cursor.fetchall()]
    return await loop.run_in_executor(None, _get_cities)

async def get_popular_preferences(city: Optional[str] = None, limit: int = 10) -> List[str]:
    loop = asyncio.get_running_loop()
    def _get_preferences():
        with get_db_connection() as conn:
            cursor = conn.cursor()
            if city:
                cursor.execute("""
                SELECT preference_text
                FROM popular_preferences
                WHERE city = ? OR city IS NULL
                ORDER BY preference_count DESC, last_used DESC
                LIMIT ?
                """, (city, limit))
            else:
                cursor.execute("""
                SELECT preference_text
                FROM popular_preferences
                ORDER BY preference_count DESC, last_used DESC
                LIMIT ?
                """, (limit,))
            return [row[0] for row in cursor.fetchall()]
    return await loop.run_in_executor(None, _get_preferences)

async def save_user_preference(user_id: int, preference_text: str, city: Optional[str] = None):
    loop = asyncio.get_running_loop()
    def _save_preference():
        with get_db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
            SELECT id, preference_count
            FROM popular_preferences
            WHERE preference_text = ? AND (city = ? OR (city IS NULL AND ? IS NULL))
            """, (preference_text, city, city))
            result = cursor.fetchone()
            if result:
                pref_id, count = result
                cursor.execute("""
                UPDATE popular_preferences
                SET preference_count = ?, last_used = CURRENT_TIMESTAMP
                WHERE id = ?
                """, (count + 1, pref_id))
            else:
                cursor.execute("""
                INSERT INTO popular_preferences (city, preference_text, preference_count, last_used)
                VALUES (?, ?, 1, CURRENT_TIMESTAMP)
                """, (city, preference_text))
            conn.commit()
    return await loop.run_in_executor(None, _save_preference)

def save_hotel_from_parser(hotel_data):
    if not hotel_data or 'name' not in hotel_data or 'category' not in hotel_data:
        logging.warning("Попытка сохранить некорректные данные отеля")
        return None
    
    hotel_data.setdefault('stars', 0)
    hotel_data.setdefault('avg_rating', 4.0)
    hotel_data.setdefault('avg_location', 4.0)
    hotel_data.setdefault('avg_room', 4.0)
    hotel_data.setdefault('avg_service', 4.0)
    hotel_data.setdefault('avg_cleanliness', 4.0)
    hotel_data.setdefault('reviews_count', 0)
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute('''
            SELECT id, avg_rating, reviews_count, stars FROM hotels
            WHERE source_url = ?
            ''', (hotel_data.get('source_url', ''),))
            existing = cursor.fetchone()
            
            if existing:
                hotel_id, current_rating, current_reviews, current_stars = existing
                cursor.execute('''
                UPDATE hotels SET
                    name = ?,
                    description = COALESCE(NULLIF(?, ''), description),
                    category = ?,
                    address = COALESCE(NULLIF(?, ''), address),
                    stars = COALESCE(NULLIF(?, ''), stars),
                    avg_rating = COALESCE(NULLIF(?, ''), avg_rating),
                    reviews_count = COALESCE(NULLIF(?, ''), reviews_count),
                    image_url = COALESCE(NULLIF(?, ''), image_url),
                    country = COALESCE(NULLIF(?, ''), country),
                    city = COALESCE(NULLIF(?, ''), city),
                    source = ?,
                    last_updated = CURRENT_TIMESTAMP,
                    avg_location = COALESCE(NULLIF(?, ''), avg_location),
                    avg_room = COALESCE(NULLIF(?, ''), avg_room),
                    avg_service = COALESCE(NULLIF(?, ''), avg_service),
                    avg_cleanliness = COALESCE(NULLIF(?, ''), avg_cleanliness)
                WHERE id = ?
                ''', (
                    hotel_data['name'],
                    hotel_data.get('description', ''),
                    hotel_data['category'],
                    hotel_data.get('address', ''),
                    hotel_data.get('stars', current_stars),
                    hotel_data.get('avg_rating', current_rating),
                    hotel_data.get('reviews_count', current_reviews),
                    hotel_data.get('image_url', ''),
                    hotel_data.get('country', 'Россия'),
                    hotel_data.get('city', 'Москва'),
                    hotel_data.get('source', 'saletur'),
                    hotel_data.get('avg_location', 0),
                    hotel_data.get('avg_room', 0),
                    hotel_data.get('avg_service', 0),
                    hotel_data.get('avg_cleanliness', 0),
                    hotel_id
                ))
                logging.info(f"Обновлен отель: {hotel_data['name']} (ID: {hotel_id})")
            else:
                cursor.execute('''
                INSERT INTO hotels (
                    name, description, category, address, stars, avg_rating, reviews_count,
                    source_url, image_url, country, city, source, last_updated,
                    avg_location, avg_room, avg_service, avg_cleanliness
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, ?, ?, ?, ?)
                ''', (
                    hotel_data['name'],
                    hotel_data.get('description', f"Отель {hotel_data['name']}"),
                    hotel_data['category'],
                    hotel_data.get('address', 'Адрес не указан'),
                    hotel_data.get('stars', 0),
                    hotel_data.get('avg_rating', 4.0),
                    hotel_data.get('reviews_count', 0),
                    hotel_data.get('source_url', ''),
                    hotel_data.get('image_url', ''),
                    hotel_data.get('country', 'Россия'),
                    hotel_data.get('city', 'Москва'),
                    hotel_data.get('source', 'saletur'),
                    hotel_data.get('avg_location', 0.0),
                    hotel_data.get('avg_room', 0.0),
                    hotel_data.get('avg_service', 0.0),
                    hotel_data.get('avg_cleanliness', 0.0)
                ))
                hotel_id = cursor.lastrowid
                logging.info(f"Добавлен новый отель: {hotel_data['name']} (ID: {hotel_id})")
            
            conn.commit()
            return hotel_id
        except Exception as e:
            logging.error(f"Ошибка сохранения отеля в БД: {e}")
            logging.error(f"Данные отеля: {hotel_data}")
            conn.rollback()
            return None

def save_review_from_parser(review_data):
    if not review_data or not review_data.get('hotel_id') or not review_data.get('full_text'):
        logging.warning(f"Попытка сохранить некорректные данные отзыва: {review_data}")
        return None
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute('''
            SELECT id FROM reviews
            WHERE hotel_id = ? AND author = ? AND date = ? AND text LIKE ?
            ''', (
                review_data['hotel_id'],
                review_data.get('author', ''),
                review_data.get('date', ''),
                f"{review_data['full_text'][:50]}%"
            ))
            existing = cursor.fetchone()
            if existing:
                logging.info(f"Отзыв уже существует в базе (ID: {existing[0]})")
                return existing[0]
            
            cursor.execute('''
            INSERT INTO reviews (
                hotel_id, author, text, rating, date, is_moderated,
                source, source_url, created_at, location, room, service, cleanliness
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, ?, ?, ?, ?)
            ''', (
                review_data['hotel_id'],
                review_data.get('author', 'Аноним'),
                review_data['full_text'],
                review_data.get('rating', 4.0),
                review_data.get('date', datetime.now().strftime("%d.%m.%Y")), 1,
                review_data.get('source', 'saletur'),
                review_data.get('source_url', ''),
                review_data.get('location', 0.0),
                review_data.get('room', 0.0),
                review_data.get('service', 0.0),
                review_data.get('cleanliness', 0.0)
            ))
            review_id = cursor.lastrowid
            logging.info(f"Добавлен новый отзыв для отеля ID {review_data['hotel_id']} (ID отзыва: {review_id})")
            
            conn.commit()
            return review_id
        except Exception as e:
            logging.error(f"Ошибка сохранения отзыва в БД: {e}")
            logging.error(f"Данные отзыва: {review_data}")
            conn.rollback()
            return None

def update_hotel_rating(hotel_id):
    with get_db_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute('''
            SELECT COUNT(*) as review_count,
                   AVG(rating) as avg_rating,
                   AVG(CASE WHEN location > 0 THEN location ELSE NULL END) as avg_location,
                   AVG(CASE WHEN room > 0 THEN room ELSE NULL END) as avg_room,
                   AVG(CASE WHEN service > 0 THEN service ELSE NULL END) as avg_service,
                   AVG(CASE WHEN cleanliness > 0 THEN cleanliness ELSE NULL END) as avg_cleanliness
            FROM reviews
            WHERE hotel_id = ? AND is_moderated = 1
            ''', (hotel_id,))
            stats = cursor.fetchone()
            
            review_count = stats[0] or 0
            avg_rating = stats[1] or 0
            avg_location = stats[2] or avg_rating or 0
            avg_room = stats[3] or avg_rating or 0
            avg_service = stats[4] or avg_rating or 0
            avg_cleanliness = stats[5] or avg_rating or 0
            
            if review_count == 0:
                avg_rating = 4.0
                avg_location = 4.0
                avg_room = 4.0
                avg_service = 4.0
                avg_cleanliness = 4.0
            
            cursor.execute('''
            UPDATE hotels
            SET avg_rating = ?,
                reviews_count = ?,
                avg_location = ?,
                avg_room = ?,
                avg_service = ?,
                avg_cleanliness = ?
            WHERE id = ?
            ''', (
                avg_rating,
                review_count,
                avg_location,
                avg_room,
                avg_service,
                avg_cleanliness,
                hotel_id
            ))
            
            logger.info(f"Обновлен рейтинг для отеля {hotel_id}: "
                        f"общий={avg_rating:.2f}, расположение={avg_location:.2f}, "
                        f"номер={avg_room:.2f}, сервис={avg_service:.2f}, чистота={avg_cleanliness:.2f}")
            conn.commit()
            return True
        except Exception as e:
            logging.error(f"Ошибка обновления рейтинга для отеля {hotel_id}: {e}")
            conn.rollback()
            return False

def get_pending_reviews(limit=10):
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        SELECT r.id, r.text, r.rating, r.author, r.date, h.name as hotel_name, h.id as hotel_id
        FROM reviews r
        JOIN hotels h ON r.hotel_id = h.id
        WHERE r.is_moderated = 0
        ORDER BY r.created_at ASC
        LIMIT ?
        """, (limit,))
        reviews = []
        for row in cursor.fetchall():
            reviews.append({
                'id': row[0],
                'text': row[1],
                'rating': row[2],
                'author': row[3],
                'date': row[4],
                'hotel_name': row[5],
                'hotel_id': row[6]
            })
        return reviews

def approve_review(review_id):
    with get_db_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""
            UPDATE reviews
            SET is_moderated = 1, moderation_date = CURRENT_TIMESTAMP
            WHERE id = ? AND is_moderated = 0
            """, (review_id,))
            success = cursor.rowcount > 0
            if success:
                cursor.execute("SELECT hotel_id FROM reviews WHERE id = ?", (review_id,))
                result = cursor.fetchone()
                if result:
                    hotel_id = result[0]
                    update_hotel_rating(hotel_id)
            conn.commit()
            return success
        except Exception as e:
            logging.error(f"Ошибка при одобрении отзыва {review_id}: {e}")
            conn.rollback()
            return False

def reject_review(review_id, reason):
    with get_db_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""
            UPDATE reviews
            SET is_moderated = 0, moderation_date = CURRENT_TIMESTAMP, moderation_reason = ?
            WHERE id = ? AND is_moderated = 0
            """, (reason, review_id))
            success = cursor.rowcount > 0
            conn.commit()
            return success
        except Exception as e:
            logging.error(f"Ошибка при отклонении отзыва {review_id}: {e}")
            conn.rollback()
            return False

async def get_hotels_by_city_and_preferences(city: str, structured_preferences: dict, limit: int = MAX_RECOMMENDATIONS) -> List[Dict]:
    loop = asyncio.get_running_loop()
    def _get_hotels():
        with get_db_connection() as conn:
            cursor = conn.cursor()
            min_rating = DEFAULT_MIN_RATING
            if structured_preferences.get("budget_range") == "high":
                min_rating = max(min_rating, 4.0)
            elif structured_preferences.get("budget_range") == "medium":
                min_rating = max(min_rating, 3.5)
            
            query_parts = [
                "SELECT id, name, description, address, stars, avg_rating, category, source_url, image_url, city, country, reviews_count,",
                "avg_location, avg_room, avg_service, avg_cleanliness"
            ]
            from_clause = "FROM hotels"
            where_clauses = [f"(avg_rating IS NULL OR avg_rating >= ?)"]
            params = [min_rating]
            
            if city.lower() not in ["any", "любой город", "вся россия", "россия"]:
                where_clauses.append("city LIKE ?")
                params.append(f"%{city}%")
            
            min_stars = structured_preferences.get("stars", 0)
            if min_stars > 0:
                where_clauses.append("stars >= ?")
                params.append(min_stars)
            
            preferred_categories = structured_preferences.get("preferred_categories", [])
            if preferred_categories:
                category_placeholders = ",".join(["?"] * len(preferred_categories))
                where_clauses.append(f"category IN ({category_placeholders})")
                params.extend(preferred_categories)
            
            query = " ".join(query_parts) + " " + from_clause
            if where_clauses:
                query += " WHERE " + " AND ".join(where_clauses)
            
            query += """
            ORDER BY
                (COALESCE(avg_rating, 4.0) * 0.6 + stars * 0.4) DESC,
                reviews_count DESC,
                last_updated DESC
            LIMIT ?
            """
            params.append(limit * 2)
            
            cursor.execute(query, params)
            results = cursor.fetchall()
            
            hotels = []
            for row in results:
                hotels.append({
                    'id': row[0],
                    'name': row[1],
                    'description': row[2],
                    'address': row[3],
                    'stars': row[4] if row[4] is not None else 0,
                    'rating': row[5] if row[5] is not None else 4.0,
                    'category': row[6],
                    'source_url': row[7],
                    'image_url': row[8],
                    'city': row[9],
                    'country': row[10],
                    'reviews_count': row[11],
                    'avg_location': row[12] if row[12] is not None else 4.0,
                    'avg_room': row[13] if row[13] is not None else 4.0,
                    'avg_service': row[14] if row[14] is not None else 4.0,
                    'avg_cleanliness': row[15] if row[15] is not None else 4.0
                })
            return hotels
    
    candidate_hotels = await loop.run_in_executor(None, _get_hotels)
    
    required_amenities = structured_preferences.get("required_amenities", [])
    if required_amenities and candidate_hotels:
        filtered_hotels = []
        for hotel in candidate_hotels:
            hotel_tags = get_hotel_tags(hotel['id'])
            hotel['tags'] = hotel_tags
            
            matches_required = all(
                any(amenity.lower() in tag.lower() for tag in hotel_tags)
                for amenity in required_amenities
            )
            if matches_required:
                filtered_hotels.append(hotel)
        
        if len(filtered_hotels) >= limit // 2:
            candidate_hotels = filtered_hotels
    
    keywords = structured_preferences.get("keywords", [])
    if keywords and candidate_hotels:
        for hotel in candidate_hotels:
            match_count = sum(
                1 for keyword in keywords
                for tag in hotel.get('tags', [])
                if keyword.lower() in tag.lower()
            )
            hotel['match_score'] = match_count
        candidate_hotels.sort(key=lambda x: x.get('match_score', 0), reverse=True)
    
    important_aspects = structured_preferences.get("important_aspects", [])
    if important_aspects and candidate_hotels:
        for hotel in candidate_hotels:
            aspect_score = 0
            aspect_weights = {
                "location": 0.3,
                "cleanliness": 0.3,
                "service": 0.3,
                "food": 0.2,
                "entertainment": 0.2,
                "value": 0.2
            }
            for aspect in important_aspects:
                weight = aspect_weights.get(aspect, 0.2)
                if aspect == "location":
                    aspect_score += hotel['avg_location'] * weight
                elif aspect == "cleanliness":
                    aspect_score += hotel['avg_cleanliness'] * weight
                elif aspect == "service":
                    aspect_score += hotel['avg_service'] * weight
                elif aspect == "food":
                    aspect_score += min(hotel['rating'] + 0.5, 5.0) * weight
                elif aspect == "entertainment":
                    aspect_score += min(hotel['rating'] + 0.3, 5.0) * weight
                elif aspect == "value":
                    aspect_score += 5.0 * weight
            hotel['aspect_score'] = aspect_score
        candidate_hotels.sort(key=lambda x: x.get('aspect_score', 0), reverse=True)
    
    return candidate_hotels[:limit]

async def get_personalized_recommendations(user_id, structured_preferences, limit=MAX_RECOMMENDATIONS):
    loop = asyncio.get_running_loop()
    def _get_recommendations():
        with get_db_connection() as conn:
            cursor = conn.cursor()
            min_rating = DEFAULT_MIN_RATING
            if structured_preferences.get("budget_range") == "high":
                min_rating = max(min_rating, 4.0)
            elif structured_preferences.get("budget_range") == "medium":
                min_rating = max(min_rating, 3.5)
            
            cursor.execute('''
            SELECT hotel_id, interaction_type FROM user_interactions
            WHERE user_id = ? AND interaction_type IN ('viewed', 'liked', 'disliked', 'visited')
            ''', (user_id,))
            interacted_hotels = cursor.fetchall()
            disliked_hotels = [row[0] for row in interacted_hotels if row[1] == 'disliked']
            liked_hotels = [row[0] for row in interacted_hotels if row[1] == 'liked']
            
            query_parts = [
                "SELECT id, name, description, address, stars, avg_rating, category, source_url, image_url, city, country, reviews_count,",
                "avg_location, avg_room, avg_service, avg_cleanliness"
            ]
            from_clause = "FROM hotels"
            where_clauses = [f"(avg_rating IS NULL OR avg_rating >= ?)"]
            params = [min_rating]
            
            if disliked_hotels:
                where_clauses.append(f"id NOT IN ({','.join(['?'] * len(disliked_hotels))})")
                params.extend(disliked_hotels)
            
            min_stars = structured_preferences.get("stars", 0)
            if min_stars > 0:
                where_clauses.append("stars >= ?")
                params.append(min_stars)
            
            preferred_categories = structured_preferences.get("preferred_categories", [])
            if preferred_categories:
                category_placeholders = ",".join(["?"] * len(preferred_categories))
                where_clauses.append(f"category IN ({category_placeholders})")
                params.extend(preferred_categories)
            
            query = " ".join(query_parts) + " " + from_clause
            if where_clauses:
                query += " WHERE " + " AND ".join(where_clauses)
            
            order_by = """
            ORDER BY
                CASE WHEN id IN ({liked_placeholders}) THEN 1 ELSE 0 END DESC,
                (COALESCE(avg_rating, 4.0) * 0.6 + stars * 0.4) DESC,
                reviews_count DESC,
                last_updated DESC
            LIMIT ?
            """.format(
                liked_placeholders=','.join(['?'] * len(liked_hotels)) if liked_hotels else 'NULL'
            )
            
            if liked_hotels:
                params.extend(liked_hotels)
            params.append(limit * 2)
            query += order_by
            
            cursor.execute(query, params)
            results = cursor.fetchall()
            
            hotels = []
            for row in results:
                hotels.append({
                    'id': row[0],
                    'name': row[1],
                    'description': row[2],
                    'address': row[3],
                    'stars': row[4] if row[4] is not None else 0,
                    'rating': row[5] if row[5] is not None else 4.0,
                    'category': row[6],
                    'source_url': row[7],
                    'image_url': row[8],
                    'city': row[9],
                    'country': row[10],
                    'reviews_count': row[11],
                    'avg_location': row[12] if row[12] is not None else 4.0,
                    'avg_room': row[13] if row[13] is not NULL else 4.0,
                    'avg_service': row[14] if row[14] is not None else 4.0,
                    'avg_cleanliness': row[15] if row[15] is not None else 4.0
                })
            return hotels
    
    candidate_hotels = await loop.run_in_executor(None, _get_recommendations)
    
    required_amenities = structured_preferences.get("required_amenities", [])
    if required_amenities and candidate_hotels:
        filtered_hotels = []
        for hotel in candidate_hotels:
            hotel_tags = get_hotel_tags(hotel['id'])
            hotel['tags'] = hotel_tags
            
            matches_required = all(
                any(amenity.lower() in tag.lower() for tag in hotel_tags)
                for amenity in required_amenities
            )
            if matches_required:
                filtered_hotels.append(hotel)
        
        if len(filtered_hotels) >= limit // 2:
            candidate_hotels = filtered_hotels
    
    keywords = structured_preferences.get("keywords", [])
    if keywords and candidate_hotels:
        for hotel in candidate_hotels:
            match_count = sum(
                1 for keyword in keywords
                for tag in hotel.get('tags', [])
                if keyword.lower() in tag.lower()
            )
            hotel['match_score'] = match_count
        candidate_hotels.sort(key=lambda x: x.get('match_score', 0), reverse=True)
    
    important_aspects = structured_preferences.get("important_aspects", [])
    if important_aspects and candidate_hotels:
        for hotel in candidate_hotels:
            aspect_score = 0
            aspect_weights = {
                "location": 0.3,
                "cleanliness": 0.3,
                "service": 0.3,
                "food": 0.2,
                "entertainment": 0.2,
                "value": 0.2
            }
            for aspect in important_aspects:
                weight = aspect_weights.get(aspect, 0.2)
                if aspect == "location":
                    aspect_score += hotel['avg_location'] * weight
                elif aspect == "cleanliness":
                    aspect_score += hotel['avg_cleanliness'] * weight
                elif aspect == "service":
                    aspect_score += hotel['avg_service'] * weight
                elif aspect == "food":
                    aspect_score += min(hotel['rating'] + 0.5, 5.0) * weight
                elif aspect == "entertainment":
                    aspect_score += min(hotel['rating'] + 0.3, 5.0) * weight
                elif aspect == "value":
                    aspect_score += 5.0 * weight
            hotel['aspect_score'] = aspect_score
        candidate_hotels.sort(key=lambda x: x.get('aspect_score', 0), reverse=True)
    
    return candidate_hotels[:limit]

def get_hotel_by_url(url):
    if not url:
        return None
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute('''
        SELECT id, name, description, category, address, stars, avg_rating, reviews_count,
               source_url, image_url, country, city, last_updated,
               avg_location, avg_room, avg_service, avg_cleanliness
        FROM hotels
        WHERE source_url = ?
        ''', (url,))
        row = cursor.fetchone()
        if row:
            return {
                'id': row[0],
                'name': row[1],
                'description': row[2],
                'category': row[3],
                'address': row[4],
                'stars': row[5] if row[5] is not None else 0,
                'avg_rating': row[6] if row[6] is not None else 4.0,
                'reviews_count': row[7],
                'source_url': row[8],
                'image_url': row[9],
                'country': row[10],
                'city': row[11],
                'last_updated': row[12],
                'avg_location': row[13] if row[13] is not None else 4.0,
                'avg_room': row[14] if row[14] is not None else 4.0,
                'avg_service': row[15] if row[15] is not None else 4.0,
                'avg_cleanliness': row[16] if row[16] is not None else 4.0
            }
        return None

def get_reviews_by_hotel(hotel_id, limit=10):
    with get_db_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute('''
            SELECT id, author, text, rating, date, source_url, location, room, service, cleanliness
            FROM reviews
            WHERE hotel_id = ?
            ORDER BY date DESC, created_at DESC
            LIMIT ?
            ''', (hotel_id, limit))
            reviews = []
            for row in cursor.fetchall():
                reviews.append({
                    'id': row[0],
                    'author': row[1],
                    'text': row[2],
                    'rating': row[3],
                    'date': row[4],
                    'source_url': row[5],
                    'location': row[6],
                    'room': row[7],
                    'service': row[8],
                    'cleanliness': row[9]
                })
            return reviews
        except Exception as e:
            logging.error(f"Ошибка получения отзывов для отеля {hotel_id}: {e}")
            return []

def get_last_update_date():
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute('''
        SELECT MAX(last_updated) FROM hotels
        ''')
        result = cursor.fetchone()
        if result and result[0]:
            try:
                return result[0].split(' ')[0]
            except Exception as e:
                logging.error(f"Ошибка конвертации даты последнего обновления: {e}")
                return (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d")
        return (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d")

def get_last_review_date():
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute('''
        SELECT MAX(date) FROM reviews
        WHERE date IS NOT NULL AND date != ''
        ''')
        result = cursor.fetchone()
        if result and result[0]:
            return result[0]
        return None

def parse_review_date(date_str):
    if not date_str or not isinstance(date_str, str):
        return None
    date_str = date_str.strip().replace('\xa0', ' ')
    formats = [
        "%d.%m.%Y", 
        "%d %B %Y",
        "%d %b %Y",
        "%Y-%m-%d",
    ]    
    month_map = {
        'января': '01', 'февраля': '02', 'марта': '03', 'апреля': '04',
        'мая': '05', 'июня': '06', 'июля': '07', 'августа': '08',
        'сентября': '09', 'октября': '10', 'ноября': '11', 'декабря': '12',
        'янв': '01', 'фев': '02', 'мар': '03', 'апр': '04',
        'май': '05', 'июн': '06', 'июл': '07', 'авг': '08',
        'сен': '09', 'окт': '10', 'ноя': '11', 'дек': '12'
    }
    
    for ru_month, num_month in month_map.items():
        if ru_month in date_str.lower():
            date_str = re.sub(r'\b' + ru_month + r'\b', num_month, date_str, flags=re.IGNORECASE)
            if re.match(r'\d{1,2}\s+\d{1,2}\s+\d{4}', date_str):
                date_str = re.sub(r'(\d{1,2})\s+(\d{1,2})\s+(\d{4})', r'\1.\2.\3', date_str)
            break
    
    for fmt in formats:
        try:
            parsed_date = datetime.strptime(date_str, fmt)
            return parsed_date.strftime("%d.%m.%Y")
        except ValueError:
            continue
    
    match = re.search(r'(\d{1,2})[./-](\d{1,2})[./-](\d{4})', date_str)
    if match:
        day, month, year = match.groups()
        try:
            day = int(day)
            month = int(month)
            year = int(year)
            if 1 <= day <= 31 and 1 <= month <= 12 and 2000 <= year <= datetime.now().year:
                return f"{day:02d}.{month:02d}.{year}"
        except ValueError:
            pass
    
    logger.warning(f"Не удалось распарсить дату: {date_str}")
    return None

def record_user_interaction(user_id, hotel_id, interaction_type):
    with get_db_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute('''
            INSERT INTO user_interactions (user_id, hotel_id, interaction_type)
            VALUES (?, ?, ?)
            ''', (user_id, hotel_id, interaction_type))
            conn.commit()
            return True
        except Exception as e:
            logging.error(f"Ошибка записи взаимодействия: {e}")
            conn.rollback()
            return False

def get_total_hotels_count():
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM hotels")
        count = cursor.fetchone()[0]
        return count

def get_hotel_tags(hotel_id):
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute('''
        SELECT tag FROM hotel_tags
        WHERE hotel_id = ?
        ORDER BY confidence DESC
        LIMIT 10
        ''', (hotel_id,))
        return [row[0] for row in cursor.fetchall()]

def get_hotel_ids_with_reviews_after_date(date_str):
    if not date_str:
        return []
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute('''
        SELECT DISTINCT hotel_id
        FROM reviews
        WHERE date > ?
        ''', (date_str,))
        return [row[0] for row in cursor.fetchall()]