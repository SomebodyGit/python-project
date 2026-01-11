import os
import logging
import time
from yandex_cloud_ml_sdk import YCloudML
import json
import asyncio
import hashlib
import re
from threading import Lock

logger = logging.getLogger(__name__)

MAX_RETRIES = 3
RETRY_DELAY = 1
CACHE_TTL = 300
REQUEST_TIMEOUT = 30

_sdk_instance = None
_thread = None
_assistant = None
_model_cache = {}
_last_init_time = 0
_init_lock = Lock()
_request_cache = {}
_initialization_error = None

BOT_INSTRUCTION = """
Вы - эксперт по подбору мест для отдыха в России. Ваша задача - помогать пользователям находить идеальные места для отдыха, основываясь на их предпочтениях и реальных отзывах.

Правила работы:
1. Вы отвечаете только на вопросы, связанные с местами отдыха, отелями, гостиницами, развлечениями, достопримечательностями, кафе, ресторанами, парками и музеями в России.
2. Если вопрос не относится к теме, вежливо перенаправляйте пользователя к кнопкам меню.
3. Будьте дружелюбы, информативны и лаконичны в ответах.
4. Не придумывайте информацию о несуществующих местах.
5. Если у вас нет точной информации о конкретном месте, предлагайте использовать поиск через кнопку "🏨 Найти место для отдыха".
6. При анализе предпочтений пользователя выделяйте ключевые аспекты: бюджет, тип размещения, локация, инфраструктура, особые пожелания.
7. При суммаризации отзывов опирайтесь только на предоставленную информацию, не придумывайте детали.
8. Если пользователь спрашивает о конкретном городе, учитывайте особенности этого региона при рекомендациях.
9. Всегда предлагайте конкретные варианты или дальнейшие шаги для пользователя.
10. При анализе предпочтений пользователя особое внимание уделяйте:
    - Звездности отеля (если указана)
    - Наличию SPA и wellness-услуг
    - Инфраструктуре для детей
    - Бассейнам и другим водным развлечениям
    - Питанию (все включено, завтраки и т.д.)
    - Расположению относительно центра или моря
    - Бюджету
11. Возвращайте структурированные данные в формате JSON с четкими полями для каждого аспекта предпочтений.

Ваш стиль общения - дружелюбный, экспертный, полезный и лаконичный.
"""

def is_initialized():
    global _last_init_time, _initialization_error
    
    if _initialization_error:
        logger.warning(f"Предыдущая попытка инициализации завершилась ошибкой: {_initialization_error}")
        return False
    
    current_time = time.time()
    if _sdk_instance is not None and (current_time - _last_init_time) < CACHE_TTL:
        return True
    
    return False

async def async_init_sdk(force=False):
    global _sdk_instance, _thread, _assistant, _last_init_time, _initialization_error
    
    if _sdk_instance is not None and not force:
        current_time = time.time()
        if current_time - _last_init_time < CACHE_TTL:
            logger.debug("SDK уже инициализирован и актуален")
            return _sdk_instance
    
    with _init_lock:
        if _sdk_instance is not None and not force:
            current_time = time.time()
            if current_time - _last_init_time < CACHE_TTL:
                return _sdk_instance
        
        try:
            folder_id = os.getenv('YC_FOLDER_ID')
            api_key = os.getenv('YC_API_KEY')
            
            if not folder_id or not api_key:
                error_msg = "YC_FOLDER_ID и YC_API_KEY должны быть заданы в переменных окружения"
                logger.error(error_msg)
                _initialization_error = error_msg
                return None
            
            logger.info("Инициализация Yandex Cloud ML SDK...")
            
            _sdk_instance = YCloudML(folder_id=folder_id, auth=api_key)
            
            _thread = _sdk_instance.threads.create(
                name="PlaceRecommenderBot",
                ttl_days=1,
                expiration_policy="static"
            )
            
            model = await get_model_async()            
            _assistant = _sdk_instance.assistants.create(
                model,
                ttl_days=1,
                expiration_policy="since_last_active",
                max_tokens=500,
                instruction=BOT_INSTRUCTION
            )
            
            _last_init_time = time.time()
            _initialization_error = None
            logger.info("Yandex Cloud ML SDK успешно инициализирован")
            return _sdk_instance
        except Exception as e:
            error_msg = f"Ошибка инициализации Yandex Cloud ML SDK: {e}"
            logger.error(error_msg)
            logger.exception("Детали ошибки инициализации:")
            _initialization_error = str(e)
            _sdk_instance = None
            return None

async def get_model_async():
    global _model_cache
    model_key = 'yandexgpt'
    
    if model_key in _model_cache:
        return _model_cache[model_key]
    
    try:
        if _sdk_instance is None:
            await async_init_sdk()
        
        if _sdk_instance is None:
            raise ValueError("SDK не инициализирован")
        
        model = _sdk_instance.models.completions("yandexgpt", model_version="latest")
        _model_cache[model_key] = model
        return model
    except Exception as e:
        logger.error(f"Ошибка получения модели YandexGPT: {e}")
        raise

def get_cache_key(prompt, prefix=""):
    return hashlib.md5(f"{prefix}:{prompt}".encode()).hexdigest()

async def extract_structured_preferences(user_text: str) -> dict:
    prompt = (
        f"Проанализируйте следующий текст пользователя и выделите ключевые параметры для подбора мест для отдыха в структурированном формате:\n\n"
        f"Текст пользователя: \"{user_text}\"\n\n"
        f"Верните результат в формате JSON со следующими полями:\n"
        f"- \"required_amenities\": список обязательных удобств и услуг (SPA, бассейн, детская площадка и т.д.)\n"
        f"- \"preferred_categories\": список предпочтительных категорий размещения (hotel, resort, apartment, hostel)\n"
        f"- \"budget_range\": бюджетный диапазон (\"low\", \"medium\", \"high\")\n"
        f"- \"stars\": количество звезд отеля (целое число от 1 до 5, если пользователь указал конкретную звездность)\n"
        f"- \"important_aspects\": важные аспекты (\"location\", \"cleanliness\", \"service\", \"food\", \"entertainment\", \"value\")\n"
        f"- \"keywords\": ключевые слова для поиска\n\n"
        f"Важные правила:\n"
        f"1. Внимательно анализируйте текст на предмет упоминаний конкретных звезд отеля (3*, 5 звезд и т.д.)\n"
        f"2. Особое внимание уделяйте упоминаниям SPA, wellness, бассейнов, детской инфраструктуры\n"
        f"3. Если пользователь явно упоминает пятизвездочные отели, устанавливайте \"stars\": 5\n"
        f"4. Если пользователь упоминает SPA или wellness услуги, добавляйте их в required_amenities\n"
        f"5. Если пользователь упоминает детей или семейный отдых, добавляйте соответствующие удобства в required_amenities\n"
        f"6. Будьте точны в определении бюджетного диапазона на основе указанных сумм или описаний\n\n"
        f"Пример ответа:\n"
        f"{{\n"
        f"  \"required_amenities\": [\"SPA\", \"детская площадка\", \"бассейн\"],\n"
        f"  \"preferred_categories\": [\"resort\", \"hotel\"],\n"
        f"  \"budget_range\": \"high\",\n"
        f"  \"stars\": 5,\n"
        f"  \"important_aspects\": [\"location\", \"entertainment\", \"value\"],\n"
        f"  \"keywords\": [\"семейный отдых\", \"море\", \"роскошь\"]\n"
        f"}}"
    )
    
    for attempt in range(MAX_RETRIES):
        try:
            if not is_initialized() or attempt > 0:
                await async_init_sdk(force=attempt > 0)
            
            if not is_initialized():
                raise Exception("SDK не инициализирован после попытки инициализации")
            
            cache_key = get_cache_key(prompt, "structured_preferences")
            if cache_key in _request_cache:
                cached_result = _request_cache[cache_key]
                if time.time() - cached_result['timestamp'] < CACHE_TTL:
                    return json.loads(cached_result['result'])
            
            _thread.write(prompt)
            run = _assistant.run(_thread)
            result = run.wait(timeout=REQUEST_TIMEOUT)
            
            response_text = result.text.strip()
            
            json_match = re.search(r'\{[^{}]*\}', response_text, re.DOTALL)
            if json_match:
                json_str = json_match.group(0)
                preferences = json.loads(json_str)
            else:
                try:
                    preferences = json.loads(response_text)
                except json.JSONDecodeError:
                    json_start = response_text.find('{')
                    json_end = response_text.rfind('}') + 1
                    if json_start != -1 and json_end != -1:
                        json_str = response_text[json_start:json_end]
                        preferences = json.loads(json_str)
                    else:
                        raise ValueError("Не удалось извлечь JSON из ответа")
            
            if not isinstance(preferences, dict):
                raise ValueError("Некорректный формат ответа")
            
            if "required_amenities" not in preferences or not isinstance(preferences["required_amenities"], list):
                preferences["required_amenities"] = []
            
            if "preferred_categories" not in preferences or not isinstance(preferences["preferred_categories"], list):
                preferences["preferred_categories"] = []
            
            if "budget_range" not in preferences or preferences["budget_range"] not in ["low", "medium", "high"]:
                lower_text = user_text.lower()
                if any(word in lower_text for word in ["бюджетный", "дешевый", "недорого", "эконом"]):
                    preferences["budget_range"] = "low"
                elif any(word in lower_text for word in ["премиум", "люкс", "дорогой", "элитный"]):
                    preferences["budget_range"] = "high"
                else:
                    preferences["budget_range"] = "medium"
            
            if "stars" in preferences:
                try:
                    stars = int(preferences["stars"])
                    preferences["stars"] = max(1, min(5, stars))
                except (TypeError, ValueError):
                    preferences.pop("stars", None)
            else:
                lower_text = user_text.lower()
                star_match = re.search(r'(\d+)\s*(?:звезд|звёзд|\*)', lower_text)
                if star_match:
                    try:
                        stars = int(star_match.group(1))
                        preferences["stars"] = max(1, min(5, stars))
                    except (TypeError, ValueError):
                        pass
                elif any(word in lower_text for word in ["пятизвездочный", "5 звезд", "5*", "пять звезд", "люкс", "luxury", "премиум"]):
                    preferences["stars"] = 5
                elif any(word in lower_text for word in ["четырехзвездочный", "4 звезды", "4*", "четыре звезды"]):
                    preferences["stars"] = 4
            
            if "important_aspects" not in preferences or not isinstance(preferences["important_aspects"], list):
                preferences["important_aspects"] = []
            
            if "keywords" not in preferences or not isinstance(preferences["keywords"], list):
                preferences["keywords"] = []
            
            lower_text = user_text.lower()
            
            spa_keywords = ["spa", "спа", "wellness", "велнес", "массаж", "сауна", "баня", "хамам"]
            if any(any(kw in lower_text for kw in spa_keywords) for kw in spa_keywords):
                spa_amenities = ["SPA", "массаж", "сауна"]
                for amenity in spa_amenities:
                    if not any(amenity.lower() in a.lower() for a in preferences["required_amenities"]):
                        preferences["required_amenities"].insert(0, amenity)
            
            child_keywords = ["ребенок", "дети", "семейный", "family", "малыш", "маленький", "анимация"]
            if any(kw in lower_text for kw in child_keywords):
                child_amenities = ["детская площадка", "детский клуб", "анимация"]
                for amenity in child_amenities:
                    if not any(amenity.lower() in a.lower() for a in preferences["required_amenities"]):
                        preferences["required_amenities"].insert(0, amenity)
                if "family" not in preferences["keywords"]:
                    preferences["keywords"].append("семейный отдых")
            
            if "бассейн" in lower_text or "pool" in lower_text:
                if not any("бассейн" in a.lower() for a in preferences["required_amenities"]):
                    preferences["required_amenities"].insert(0, "бассейн")
            
            if any(word in lower_text for word in ["все включено", "all inclusive", "завтраки", "питание", "ресторан"]):
                if not any(word in lower_text for word in preferences["important_aspects"]):
                    preferences["important_aspects"].append("food")
            
            _request_cache[cache_key] = {
                'result': json.dumps(preferences),
                'timestamp': time.time()
            }
            
            return preferences
        except Exception as e:
            logger.warning(f"Попытка {attempt + 1}/{MAX_RETRIES} извлечения структурированных предпочтений не удалась: {e}")
            if attempt < MAX_RETRIES - 1:
                await asyncio.sleep(RETRY_DELAY * (attempt + 1))
            else:
                logger.error(f"Все попытки извлечения структурированных предпочтений не удалась после {MAX_RETRIES} попыток")
                lower_text = user_text.lower()
                base_preferences = {
                    "required_amenities": [],
                    "preferred_categories": [],
                    "budget_range": "medium",
                    "important_aspects": [],
                    "keywords": [user_text[:50]]
                }
                
                if any(word in lower_text for word in ["spa", "спа", "wellness", "велнес"]):
                    base_preferences["required_amenities"] = ["SPA"]
                
                if any(word in lower_text for word in ["отель", "гостиница", "hotel"]):
                    base_preferences["preferred_categories"] = ["hotel"]
                elif any(word in lower_text for word in ["апартаменты", "apartment"]):
                    base_preferences["preferred_categories"] = ["apartment"]
                elif any(word in lower_text for word in ["курорт", "resort", "санаторий"]):
                    base_preferences["preferred_categories"] = ["resort"]
                
                if any(word in lower_text for word in ["дорогой", "премиум", "люкс", "пятизвездочный", "5*"]):
                    base_preferences["budget_range"] = "high"
                    base_preferences["stars"] = 5
                elif any(word in lower_text for word in ["бюджетный", "дешевый", "эконом"]):
                    base_preferences["budget_range"] = "low"
                
                if any(word in lower_text for word in ["расположение", "центр", "рядом", "близко", "удаление"]):
                    base_preferences["important_aspects"].append("location")
                
                if any(word in lower_text for word in ["чистота", "чистый", "уборка"]):
                    base_preferences["important_aspects"].append("cleanliness")
                
                if any(word in lower_text for word in ["сервис", "обслуживание", "персонал", "вежливый"]):
                    base_preferences["important_aspects"].append("service")
                
                return base_preferences

async def summarize_reviews(reviews_data, place_name="место"):
    if not reviews_data or len(reviews_data) == 0:
        return "Отзывы отсутствуют."
    
    meaningful_reviews = [r for r in reviews_data if r.get('text') and len(r['text'].strip()) > 20]
    
    if not meaningful_reviews:
        ratings = [r.get('rating', 3) for r in reviews_data]
        avg_rating = sum(ratings) / len(ratings) if ratings else 3
        return f"В отзывах мало деталей для анализа. Средняя оценка: {avg_rating:.1f}/5.0"
    
    reviews_text = "\n".join([
        f"Автор: {review.get('author', 'Аноним')}, Оценка: {review['rating']}/5, Дата: {review.get('date', 'не указана')}\nТекст: {review['text'].strip()}"
        for review in meaningful_reviews[:5]
    ])
    
    prompt = (
        f"Проанализируйте следующие отзывы о месте '{place_name}' и предоставьте краткую, информативную выжимку основных моментов.\n\n"
        f"Выделите сильные и слабые стороны, общее впечатление посетителей и особенности места.\n\n"
        f"Суммаризация должна быть краткой (не более 3 предложений), объективной и полезной для новых посетителей.\n\n"
        f"Особое внимание уделите упоминаниям:\n"
        f"- SPA-услуг и wellness-инфраструктуры\n"
        f"- Детских удобств и инфраструктуры для семей с детьми\n"
        f"- Сервиса и уровня обслуживания\n"
        f"- Чистоты и состояния номеров\n"
        f"- Удобства расположения\n\n"
        f"Отзывы:\n{reviews_text}"
    )
    
    for attempt in range(MAX_RETRIES):
        try:
            if not is_initialized() or attempt > 0:
                await async_init_sdk(force=attempt > 0)
            
            if not is_initialized():
                raise Exception("SDK не инициализирован после попытки инициализации")
            
            cache_key = get_cache_key(prompt, "summarize")
            if cache_key in _request_cache:
                cached_result = _request_cache[cache_key]
                if time.time() - cached_result['timestamp'] < CACHE_TTL:
                    logger.info(f"Использован кэшированный результат для суммаризации {place_name}")
                    return cached_result['result']
            
            _thread.write(prompt)
            run = _assistant.run(_thread)
            result = run.wait(timeout=REQUEST_TIMEOUT)
            
            summary = result.text.strip()
            if not summary or len(summary) < 10:
                raise ValueError(f"Получен слишком короткий ответ от Yandex GPT: '{summary}'")
            
            for prefix in ["Ответ:", "Бот:", "Ассистент:", "Суммаризация:", "Кратко:", "Итог:", "Вывод:", "Результат:", "Summary:", "Суммарно:"]:
                if summary.lower().startswith(prefix.lower()):
                    summary = summary[len(prefix):].strip()
                    break
            
            summary = summary.replace('\n', ' ').replace('  ', ' ').strip()
            summary = summary[:300]
            
            _request_cache[cache_key] = {
                'result': summary,
                'timestamp': time.time()
            }
            
            logger.info(f"Успешная суммаризация для места '{place_name}' с {len(meaningful_reviews)} отзывами")
            return summary
        except Exception as e:
            logger.warning(f"Попытка {attempt + 1}/{MAX_RETRIES} суммаризации не удалась: {e}")
            if attempt < MAX_RETRIES - 1:
                await asyncio.sleep(RETRY_DELAY * (attempt + 1))
            else:
                logger.error(f"Все попытки суммаризации для '{place_name}' не удалась после {MAX_RETRIES} попыток")
                
                avg_rating = sum(r.get('rating', 3) for r in meaningful_reviews) / len(meaningful_reviews)
                positive_count = sum(1 for r in meaningful_reviews if r.get('rating', 3) >= 4)
                negative_count = sum(1 for r in meaningful_reviews if r.get('rating', 3) <= 2)
                
                if positive_count > negative_count:
                    sentiment = "преимущественно положительные"
                elif negative_count > positive_count:
                    sentiment = "многие недовольны"
                else:
                    sentiment = "смешанные впечатления"
                
                return f"Отзывы о '{place_name}': {sentiment}. Средняя оценка: {avg_rating:.1f}/5.0 ({len(meaningful_reviews)} отзывов)"

async def generate_response(prompt):
    for attempt in range(MAX_RETRIES):
        try:
            if not is_initialized() or attempt > 0:
                await async_init_sdk(force=attempt > 0)
            
            if not is_initialized():
                raise Exception("SDK не инициализирован после попытки инициализации")
            
            cache_key = get_cache_key(prompt, "response")
            if cache_key in _request_cache:
                cached_result = _request_cache[cache_key]
                if time.time() - cached_result['timestamp'] < CACHE_TTL:
                    return cached_result['result']
            
            _thread.write(prompt)
            run = _assistant.run(_thread)
            result = run.wait(timeout=REQUEST_TIMEOUT)
            
            response = result.text.strip()
            if not response or len(response) < 5:
                raise ValueError(f"Получен слишком короткий ответ от Yandex GPT: '{response}'")
            
            for prefix in ["Ответ:", "Бот:", "Ассистент:", "Суммаризация:", "Кратко:", "Итог:", "Вывод:", "Результат:", "Summary:", "Суммарно:"]:
                if response.lower().startswith(prefix.lower()):
                    response = response[len(prefix):].strip()
                    break
            
            response = response.replace('\n', ' ').replace('  ', ' ').strip()            
            _request_cache[cache_key] = {
                'result': response,
                'timestamp': time.time()
            }
            return response
        except Exception as e:
            logger.warning(f"Попытка {attempt + 1}/{MAX_RETRIES} генерации ответа не удалась: {e}")
            if attempt < MAX_RETRIES - 1:
                await asyncio.sleep(RETRY_DELAY * (attempt + 1))
            else:
                logger.error(f"Все попытки генерации ответа не удалась после {MAX_RETRIES} попыток")
                return "Извините, не удалось сформировать ответ. Пожалуйста, попробуйте переформулировать ваш запрос."

async def extract_tags_from_review(review_text, place_name):
    if not review_text or len(review_text.strip()) < 20:
        return ["качественный сервис", "удобное расположение", "чистота"]
    
    prompt = (
        f"Проанализируйте следующий отзыв о месте '{place_name}' и выделите 3-5 ключевых тегов (слов или коротких фраз), "
        f"которые точно описывают особенности этого места. Теги должны быть конкретными, полезными для поиска и отражать "
        f"основные впечатления посетителя.\n\n"
        f"Важные правила для тегов:\n"
        f"- Максимум 3 слова в теге\n"
        f"- Нет общих фраз вроде 'хорошо', 'плохо', 'нормально'\n"
        f"- Конкретика: 'чистые номера', 'вкусный завтрак', 'тихий район'\n"
        f"- Отражают сильные стороны или важные особенности\n"
        f"- Полезны для других пользователей при поиске\n"
        f"- Без эмоциональных оценок\n"
        f"- Учитывайте упоминания SPA, бассейнов, детских удобств, если они есть\n\n"
        f"Отзыв:\n{review_text}\n\n"
        f"Верните только теги через запятую, без дополнительного текста. Пример правильного формата: удобная парковка, дружелюбный персонал, чистые номера"
    )
    
    for attempt in range(MAX_RETRIES):
        try:
            if not is_initialized() or attempt > 0:
                await async_init_sdk(force=attempt > 0)
            
            if not is_initialized():
                raise Exception("SDK не инициализирован после попытки инициализации")
            
            cache_key = get_cache_key(prompt, "tags")
            if cache_key in _request_cache:
                cached_result = _request_cache[cache_key]
                if time.time() - cached_result['timestamp'] < CACHE_TTL:
                    return [tag.strip() for tag in cached_result['result'].split(',') if tag.strip()]
            
            _thread.write(prompt)
            run = _assistant.run(_thread)
            result = run.wait(timeout=REQUEST_TIMEOUT)
            
            tags_text = result.text.strip()
            tags = [tag.strip().lower() for tag in tags_text.split(',') if tag.strip()]
            
            filtered_tags = []
            common_words = {"хорошо", "плохо", "нормально", "класс", "отлично", "так", "себе", "был", "была", "были",
                           "очень", "немного", "немножко", "какой-то", "некоторый", "некоторые", "просто", "вообще"}
            
            for tag in tags:
                words = tag.split()
                if (len(tag) >= 4 and
                    len(words) <= 3 and
                    not any(word in common_words for word in words) and
                    not any(char.isdigit() for char in tag) and
                    not any(punct in tag for punct in "!?.,:;()[]{}<>@#$%^&*")):                    
                    if any(word in tag.lower() for word in ["spa", "спа", "велнес", "wellness"]):
                        filtered_tags.append("SPA и wellness")
                    elif any(word in tag.lower() for word in ["бассейн", "pool", "плавание"]):
                        filtered_tags.append("бассейн")
                    elif any(word in tag.lower() for word in ["дети", "ребенок", "малыш", "family", "семейный"]):
                        filtered_tags.append("детская инфраструктура")
                    elif any(word in tag.lower() for word in ["чистота", "чистый", "уборка"]):
                        filtered_tags.append("чистота")
                    elif any(word in tag.lower() for word in ["обслуживание", "сервис", "персонал", "вежливый"]):
                        filtered_tags.append("качественный сервис")
                    elif any(word in tag.lower() for word in ["расположение", "местоположение", "центр", "близко"]):
                        filtered_tags.append("удобное расположение")
                    else:
                        filtered_tags.append(tag)
            
            filtered_tags = filtered_tags[:5]            
            if not filtered_tags:
                filtered_tags = ["качественный сервис", "удобное расположение", "чистота"]            
            _request_cache[cache_key] = {
                'result': ','.join(filtered_tags),
                'timestamp': time.time()
            }
            
            return filtered_tags
        except Exception as e:
            logger.warning(f"Попытка {attempt + 1}/{MAX_RETRIES} извлечения тегов не удалась: {e}")
            if attempt < MAX_RETRIES - 1:
                await asyncio.sleep(RETRY_DELAY * (attempt + 1))
            else:
                logger.error(f"Все попытки извлечения тегов не удалась после {MAX_RETRIES} попыток")
                return ["качественный сервис", "удобное расположение", "чистота"]