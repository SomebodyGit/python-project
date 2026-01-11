import asyncio
import json
import logging
import sqlite3
import os
from datetime import datetime, timedelta
import time
import re
import signal
from typing import List, Dict, Optional, Union, Tuple, Any
import aiohttp
import hashlib
from aiogram import Bot, Dispatcher, types
from aiogram.filters import Command
from aiogram.filters.state import StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.exceptions import TelegramBadRequest
from aiogram.utils.keyboard import ReplyKeyboardBuilder, InlineKeyboardBuilder
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from config import (
    BOT_TOKEN, ADMIN_ID, DB_PATH, PARSE_INTERVAL,
    YC_FOLDER_ID, YC_API_KEY, DEFAULT_MIN_RATING,
    MAX_RECOMMENDATIONS, CACHE_DURATION
)
from database import (
    init_db,
    add_user,
    get_personalized_recommendations,
    record_user_interaction,
    update_hotel_rating,
    get_reviews_by_hotel,
    get_last_update_date,
    get_total_hotels_count,
    get_hotels_by_city_and_preferences,
    get_all_cities,
    get_hotel_tags,
    get_popular_preferences,
    save_user_preference,
    get_pending_reviews,
    approve_review,
    reject_review
)
from parser import run_background_parser
from yandex_gpt import async_init_sdk, summarize_reviews, is_initialized, extract_structured_preferences, extract_tags_from_review, generate_response
from cache_manager import CacheManager
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("bot.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)
cache_manager = CacheManager(max_size=1000, default_ttl=CACHE_DURATION)
bot = Bot(token=BOT_TOKEN)
dp = Dispatcher(storage=MemoryStorage())
scheduler = AsyncIOScheduler()
background_parser_task = None
PERSISTENT_CITIES = ["Москва", "Санкт-Петербург", "Новосибирск", "Екатеринбург", "Казань", "Сочи"]

class RecommendationState(StatesGroup):
    waiting_for_city = State()
    waiting_for_preferences = State()
    showing_recommendations = State()
    waiting_for_feedback = State()

class ReviewState(StatesGroup):
    waiting_for_hotel = State()
    waiting_for_text = State()
    waiting_for_rating = State()

class ModerationState(StatesGroup):
    waiting_for_review_action = State()

def clean_hotel_name(name):
    if not name:
        return name
    patterns = [
        r'^\d+\.\s*Отзыв на\s+',
        r'^\d+\.\s*',
        r'^Отзыв на\s+',
        r'^отзыв на\s+',
        r'^review on\s+',
        r'^Review on\s+'
    ]
    cleaned = name
    for pattern in patterns:
        cleaned = re.sub(pattern, '', cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r'\s+', ' ', cleaned).strip()
    if len(cleaned) > 100:
        cleaned = cleaned[:97] + '...'
    return cleaned

def format_rating(rating_value):
    if rating_value is None or rating_value <= 0:
        return "рейтинг не указан"
    full_stars = int(rating_value)
    has_half_star = (rating_value - full_stars) >= 0.5
    empty_stars = 5 - full_stars - (1 if has_half_star else 0)
    stars_display = "⭐" * full_stars
    if has_half_star:
        stars_display += "⭐"
    stars_display += "☆" * empty_stars
    return f"{stars_display} ({rating_value:.1f}/5.0)"

async def return_to_main_menu(message: types.Message, state: FSMContext):
    await state.clear()
    user_id = message.from_user.id
    if user_id == ADMIN_ID:
        kb = [
            [types.KeyboardButton(text="🏨 Найти место для отдыха")],
            [types.KeyboardButton(text="⭐ Оставить отзыв")],
            [types.KeyboardButton(text="📊 Статистика")]
        ]
    else:
        kb = [
            [types.KeyboardButton(text="🏨 Найти место для отдыха")],
            [types.KeyboardButton(text="⭐ Оставить отзыв")]
        ]
    keyboard = types.ReplyKeyboardMarkup(keyboard=kb, resize_keyboard=True)
    await message.answer("Вы вернулись в главное меню", reply_markup=keyboard)

@dp.message(Command("start"))
async def cmd_start(message: types.Message, state: FSMContext):
    user_id = message.from_user.id
    username = message.from_user.username or f"user_{user_id}"
    add_user(user_id, username)
    if user_id == ADMIN_ID:
        kb = [
            [types.KeyboardButton(text="🏨 Найти место для отдыха")],
            [types.KeyboardButton(text="⭐ Оставить отзыв")],
            [types.KeyboardButton(text="📊 Статистика")]
        ]
    else:
        kb = [
            [types.KeyboardButton(text="🏨 Найти место для отдыха")],
            [types.KeyboardButton(text="⭐ Оставить отзыв")]
        ]
    keyboard = types.ReplyKeyboardMarkup(keyboard=kb, resize_keyboard=True)
    welcome_text = (
        "Привет! Я бот для подбора идеальных мест отдыха в России.\n"
        "Я помогу вам найти лучшие отели, гостиницы и другие места для отдыха, "
        "основываясь на ваших предпочтениях и реальных отзывах пользователей.\n\n"
        "Что бы вы хотели сделать?"
    )
    await message.answer(welcome_text, reply_markup=keyboard)

@dp.message(lambda message: message.text == "🔙 Назад")
async def cmd_back(message: types.Message, state: FSMContext):
    current_state = await state.get_state()
    if current_state == RecommendationState.waiting_for_preferences.state:
        await start_recommendation_process(message, state)
        return
    elif current_state in [RecommendationState.showing_recommendations.state,
                           RecommendationState.waiting_for_feedback.state]:
        kb = [
            [types.KeyboardButton(text="🔄 Начать новый поиск")],
            [types.KeyboardButton(text="🏠 Вернуться в меню")]
        ]
        keyboard = types.ReplyKeyboardMarkup(keyboard=kb, resize_keyboard=True)
        await message.answer("Хотите начать новый поиск или вернуться в главное меню?", reply_markup=keyboard)
        return
    
    await return_to_main_menu(message, state)

@dp.message(lambda message: message.text == "🏠 Вернуться в меню")
async def cmd_back_to_menu(message: types.Message, state: FSMContext):
    await return_to_main_menu(message, state)

@dp.message(lambda message: message.text == "🔄 Начать новый поиск")
async def restart_search(message: types.Message, state: FSMContext):
    await start_recommendation_process(message, state)

@dp.message(lambda message: message.text == "⭐ Оставить отзыв")
async def review_start(message: types.Message, state: FSMContext):
    with sqlite3.connect(DB_PATH) as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT h.id, h.name, h.city
            FROM hotels h
            ORDER BY h.last_updated DESC
            LIMIT 20
        """)
        hotels = cursor.fetchall()
    
    if not hotels:
        await message.answer("В базе пока нет мест для отзывов. Попробуйте обновить базу данных.")
        await return_to_main_menu(message, state)
        return
    
    kb_builder = ReplyKeyboardBuilder()
    hotels_map = {}
    for hotel_id, name, city in hotels:
        button_text = f"{name} ({city})"
        kb_builder.button(text=button_text)
        hotels_map[button_text] = hotel_id
    
    kb_builder.button(text="🔙 Назад")
    kb_builder.adjust(2)
    keyboard = kb_builder.as_markup(resize_keyboard=True)
    
    await message.answer(
        "Выберите место, о котором хотите оставить отзыв:",
        reply_markup=keyboard
    )
    await state.set_state(ReviewState.waiting_for_hotel)
    await state.update_data(hotels=hotels_map)

@dp.message(ReviewState.waiting_for_hotel)
async def process_hotel_selection(message: types.Message, state: FSMContext):
    if message.text == "🔙 Назад":
        await return_to_main_menu(message, state)
        return
    
    data = await state.get_data()
    hotels_map = data.get("hotels", {})
    
    selected_hotel = hotels_map.get(message.text)
    if not selected_hotel:
        await message.answer("Пожалуйста, выберите место из списка")
        return
    
    hotel_id = selected_hotel
    hotel_name = message.text.split(' (')[0]
    
    await state.update_data(hotel_id=hotel_id, hotel_name=hotel_name)
    
    kb_builder = ReplyKeyboardBuilder()
    kb_builder.button(text="🔙 Назад")
    kb_builder.adjust(1)
    keyboard = kb_builder.as_markup(resize_keyboard=True)
    
    await message.answer(
        f"Вы выбрали: {hotel_name}\n"
        "Напишите ваш отзыв (минимум 20 символов):",
        reply_markup=keyboard
    )
    await state.set_state(ReviewState.waiting_for_text)

@dp.message(ReviewState.waiting_for_text)
async def process_review_text(message: types.Message, state: FSMContext):
    if message.text == "🔙 Назад":
        await return_to_main_menu(message, state)
        return
    
    if len(message.text.strip()) < 20:
        await message.answer("Отзыв должен содержать минимум 20 символов. Пожалуйста, напишите более подробный отзыв.")
        return
    
    await state.update_data(review_text=message.text)
    
    kb_builder = ReplyKeyboardBuilder()
    kb_builder.button(text="⭐⭐⭐⭐⭐ Отлично (5)")
    kb_builder.button(text="⭐⭐⭐⭐ Хорошо (4)")
    kb_builder.button(text="⭐⭐⭐ Удовлетворительно (3)")
    kb_builder.button(text="⭐⭐ Плохо (2)")
    kb_builder.button(text="⭐ Ужасно (1)")
    kb_builder.button(text="🔙 Назад")
    kb_builder.adjust(2)
    keyboard = kb_builder.as_markup(resize_keyboard=True)
    
    await message.answer("Оцените место от 1 до 5:", reply_markup=keyboard)
    await state.set_state(ReviewState.waiting_for_rating)

@dp.message(ReviewState.waiting_for_rating)
async def process_review_rating(message: types.Message, state: FSMContext):
    if message.text == "🔙 Назад":
        await return_to_main_menu(message, state)
        return
    
    rating_map = {
        "⭐⭐⭐⭐⭐ Отлично (5)": 5.0,
        "⭐⭐⭐⭐ Хорошо (4)": 4.0,
        "⭐⭐⭐ Удовлетворительно (3)": 3.0,
        "⭐⭐ Плохо (2)": 2.0,
        "⭐ Ужасно (1)": 1.0
    }
    rating = rating_map.get(message.text)
    if rating is None:
        try:
            rating = float(re.search(r'\d+', message.text).group())
            if rating < 1 or rating > 5:
                raise ValueError
        except (ValueError, AttributeError):
            await message.answer("Пожалуйста, выберите оценку от 1 до 5, используя кнопки ниже")
            return
    
    data = await state.get_data()
    hotel_id = data["hotel_id"]
    hotel_name = data["hotel_name"]
    review_text = data["review_text"]
    user_id = message.from_user.id
    
    try:
        with sqlite3.connect(DB_PATH) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT INTO reviews (hotel_id, user_id, text, rating, author, is_moderated)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', (
                hotel_id,
                user_id,
                review_text,
                rating,
                message.from_user.username or f"user_{user_id}",
                0
            ))
            conn.commit()
            review_id = cursor.lastrowid
        
        try:
            moderation_text = (
                f"🆕 <b>Новый отзыв на модерацию</b>\n"
                f"🏨 Место: {hotel_name}\n"
                f"⭐ Оценка: {rating}\n"
                f"👤 Пользователь: @{message.from_user.username or 'аноним'} (ID: {user_id})\n"
                f"📝 Текст отзыва:\n{review_text}"
            )
            await bot.send_message(
                ADMIN_ID,
                moderation_text,
                parse_mode="HTML",
                reply_markup=types.InlineKeyboardMarkup(inline_keyboard=[
                    [
                        types.InlineKeyboardButton(text="✅ Одобрить", callback_data=f"mod_approve_{review_id}"),
                        types.InlineKeyboardButton(text="❌ Отклонить", callback_data=f"mod_reject_{review_id}")
                    ]
                ])
            )
        except Exception as e:
            logger.error(f"Ошибка отправки сообщения админу: {e}")
        
        stars = "⭐" * int(rating) + "☆" * (5 - int(rating))
        await message.answer(
            f"✅ Спасибо за ваш отзыв!\n"
            f"Ваша оценка: {stars}\n"
            "Отзыв будет проверен модератором и опубликован после одобрения."
        )
    except Exception as e:
        logger.error(f"Ошибка при сохранении отзыва: {e}")
        await message.answer(
            "❌ Произошла ошибка при сохранении отзыва. Пожалуйста, попробуйте еще раз позже."
        )
    
    await return_to_main_menu(message, state)

@dp.message(lambda message: message.text == "📊 Статистика")
async def show_statistics(message: types.Message):
    """Показывает статистику базы данных. Доступно только администратору."""
    if message.from_user.id != ADMIN_ID:
        await message.answer("⛔ Эта команда доступна только администратору.")
        return
    
    total_hotels = get_total_hotels_count()
    last_update = get_last_update_date()
    
    with sqlite3.connect(DB_PATH) as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT city, COUNT(*) as count
            FROM hotels
            GROUP BY city
            ORDER BY count DESC
            LIMIT 3
        """)
        top_cities = cursor.fetchall()
    
    top_cities_text = "\n".join([f"• {city}: {count} мест" for city, count in top_cities])
    
    with sqlite3.connect(DB_PATH) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM reviews WHERE is_moderated = 1")
        approved_reviews = cursor.fetchone()[0]
        
        cursor.execute("SELECT COUNT(*) FROM reviews WHERE is_moderated = 0")
        pending_reviews = cursor.fetchone()[0]
    
    stats_message = (
        f"📈 <b>Статистика базы данных:</b>\n"
        f"🏨 Всего мест: {total_hotels}\n"
        f"🔄 Последнее обновление: {last_update}\n"
        f"⭐ Всего отзывов: {approved_reviews + pending_reviews}\n"
        f"✅ Одобренных: {approved_reviews}\n"
        f"⏳ На модерации: {pending_reviews}\n"
        f"🏙️ <b>Топ-3 городов по количеству мест:</b>\n"
        f"{top_cities_text}\n\n"
        "База данных регулярно обновляется с информацией из открытых источников."
    )
    
    kb_builder = ReplyKeyboardBuilder()
    kb_builder.button(text="🏠 Вернуться в меню")
    kb_builder.adjust(1)
    keyboard = kb_builder.as_markup(resize_keyboard=True)
    
    await message.answer(stats_message, parse_mode="HTML", reply_markup=keyboard)

@dp.message(Command("moderate"))
async def cmd_moderate(message: types.Message, state: FSMContext):
    if message.from_user.id != ADMIN_ID:
        await message.answer("⛔ Эта команда доступна только администратору.")
        return
    
    pending_reviews = get_pending_reviews(limit=5)
    if not pending_reviews:
        await message.answer("Нет отзывов, ожидающих модерации.")
        return
    
    keyboard = InlineKeyboardBuilder()
    for review in pending_reviews:
        keyboard.button(
            text=f"{review['hotel_name'][:15]}... ({review['rating']})",
            callback_data=f"mod_review_{review['id']}"
        )
    keyboard.adjust(1)
    
    await message.answer(
        "📝 <b>Отзывы на модерации:</b>\n"
        "Выберите отзыв для проверки:",
        parse_mode="HTML",
        reply_markup=keyboard.as_markup()
    )
    await state.set_state(ModerationState.waiting_for_review_action)

@dp.callback_query(lambda c: c.data.startswith("mod_review_"))
async def process_moderation_selection(callback: types.CallbackQuery, state: FSMContext):
    if callback.from_user.id != ADMIN_ID:
        await callback.answer("⛔ Эта функция доступна только администратору.", show_alert=True)
        return
    
    review_id = int(callback.data.split("_")[2])
    
    with sqlite3.connect(DB_PATH) as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT r.id, r.text, r.rating, r.author, r.date, h.name as hotel_name, h.id as hotel_id
            FROM reviews r
            JOIN hotels h ON r.hotel_id = h.id
            WHERE r.id = ? AND r.is_moderated = 0
        """, (review_id,))
        review = cursor.fetchone()
    
    if not review:
        await callback.message.edit_text("Отзыв не найден или уже модерирован.")
        return
    
    review_data = {
        'id': review[0],
        'text': review[1],
        'rating': review[2],
        'author': review[3],
        'date': review[4],
        'hotel_name': review[5],
        'hotel_id': review[6]
    }
    
    await state.update_data(review=review_data)
    
    keyboard = InlineKeyboardBuilder()
    keyboard.button(text="✅ Одобрить", callback_data=f"mod_approve_{review_id}")
    keyboard.button(text="❌ Отклонить", callback_data=f"mod_reject_{review_id}")
    keyboard.button(text="🔙 Назад", callback_data="mod_back")
    keyboard.adjust(2)
    
    await callback.message.edit_text(
        f"📝 <b>Отзыв на модерацию</b>\n"
        f"🏨 Отель: {review_data['hotel_name']}\n"
        f"⭐ Оценка: {review_data['rating']}\n"
        f"👤 Автор: {review_data['author']}\n"
        f"📅 Дата: {review_data['date']}\n"
        f"📄 Текст отзыва:\n{review_data['text']}",
        parse_mode="HTML",
        reply_markup=keyboard.as_markup()
    )
    await state.set_state(ModerationState.waiting_for_review_action)
    await callback.answer()

@dp.callback_query(lambda c: c.data.startswith("mod_approve_"))
async def approve_moderation(callback: types.CallbackQuery, state: FSMContext):
    if callback.from_user.id != ADMIN_ID:
        await callback.answer("⛔ Эта функция доступна только администратору.", show_alert=True)
        return
    
    review_id = int(callback.data.split("_")[2])
    data = await state.get_data()
    review = data.get("review", {})
    hotel_id = review.get("hotel_id", 0)
    
    success = approve_review(review_id)
    if success:
        update_hotel_rating(hotel_id)
        cache_manager.invalidate_hotel_reviews(hotel_id)
        
        try:
            if not is_initialized():
                await async_init_sdk(force=True)
            if is_initialized():
                tags = await extract_tags_from_review(review['text'], review['hotel_name'])
                if tags:
                    with sqlite3.connect(DB_PATH) as conn:
                        cursor = conn.cursor()
                        for tag in tags[:5]:
                            cursor.execute('''
                                INSERT OR IGNORE INTO hotel_tags (hotel_id, tag, source, confidence)
                                VALUES (?, ?, 'ai', 0.8)
                            ''', (hotel_id, tag.lower()))
                        conn.commit()
                    logger.info(f"Добавлены теги для отеля {hotel_id}: {tags}")
        except Exception as e:
            logger.error(f"Ошибка при извлечении тегов из отзыва: {e}")
        
        await callback.message.edit_text(
            "✅ Отзыв успешно одобрен и опубликован!"
        )
    else:
        await callback.message.edit_text(
            "❌ Не удалось одобрить отзыв. Возможно, он уже был обработан."
        )
    
    pending_reviews = get_pending_reviews(limit=5)
    if pending_reviews:
        keyboard = InlineKeyboardBuilder()
        for review in pending_reviews:
            keyboard.button(
                text=f"{review['hotel_name'][:15]}... ({review['rating']})",
                callback_data=f"mod_review_{review['id']}"
            )
        keyboard.adjust(1)
        
        await callback.message.answer(
            "📝 <b>Отзывы на модерации:</b>\n"
            "Выберите отзыв для проверки:",
            parse_mode="HTML",
            reply_markup=keyboard.as_markup()
        )
    else:
        await callback.message.answer("Все отзывы обработаны!")
    
    await state.clear()
    await callback.answer()

@dp.callback_query(lambda c: c.data.startswith("mod_reject_"))
async def reject_moderation(callback: types.CallbackQuery, state: FSMContext):
    if callback.from_user.id != ADMIN_ID:
        await callback.answer("⛔ Эта функция доступна только администратору.", show_alert=True)
        return
    
    review_id = int(callback.data.split("_")[2])
    
    reason_keyboard = InlineKeyboardBuilder()
    reasons = ["Спам", "Нецензурная лексика", "Фальшивый отзыв", "Нарушение правил", "Другая причина"]
    for reason in reasons:
        reason_keyboard.button(text=reason, callback_data=f"reject_reason_{review_id}_{reason}")
    reason_keyboard.adjust(1)
    
    await callback.message.edit_text(
        "Выберите причину отклонения отзыва:",
        reply_markup=reason_keyboard.as_markup()
    )
    await callback.answer()

@dp.callback_query(lambda c: c.data.startswith("reject_reason_"))
async def process_reject_reason(callback: types.CallbackQuery, state: FSMContext):
    if callback.from_user.id != ADMIN_ID:
        await callback.answer("⛔ Эта функция доступна только администратору.", show_alert=True)
        return
    
    parts = callback.data.split("_")
    review_id = int(parts[2])
    reason = "_".join(parts[3:])
    
    success = reject_review(review_id, reason)
    if success:
        await callback.message.edit_text(
            f"❌ Отзыв успешно отклонен.\n"
            f"Причина: {reason.replace('_', ' ')}"
        )
    else:
        await callback.message.edit_text(
            "Не удалось отклонить отзыв. Возможно, он уже был обработан."
        )
    
    pending_reviews = get_pending_reviews(limit=5)
    if pending_reviews:
        keyboard = InlineKeyboardBuilder()
        for review in pending_reviews:
            keyboard.button(
                text=f"{review['hotel_name'][:15]}... ({review['rating']})",
                callback_data=f"mod_review_{review['id']}"
            )
        keyboard.adjust(1)
        
        await callback.message.answer(
            "📝 <b>Отзывы на модерации:</b>\n"
            "Выберите отзыв для проверки:",
            parse_mode="HTML",
            reply_markup=keyboard.as_markup()
        )
    else:
        await callback.message.answer("Все отзывы обработаны!")
    
    await state.clear()
    await callback.answer()

@dp.callback_query(lambda c: c.data == "mod_back")
async def back_to_moderation_list(callback: types.CallbackQuery, state: FSMContext):
    if callback.from_user.id != ADMIN_ID:
        await callback.answer("⛔ Эта функция доступна только администратору.", show_alert=True)
        return
    
    pending_reviews = get_pending_reviews(limit=5)
    if not pending_reviews:
        await callback.message.edit_text("Нет отзывов, ожидающих модерации.")
        await state.clear()
        return
    
    keyboard = InlineKeyboardBuilder()
    for review in pending_reviews:
        keyboard.button(
            text=f"{review['hotel_name'][:15]}... ({review['rating']})",
            callback_data=f"mod_review_{review['id']}"
        )
    keyboard.adjust(1)
    
    await callback.message.edit_text(
        "📝 <b>Отзывы на модерации:</b>\n"
        "Выберите отзыв для проверки:",
        parse_mode="HTML",
        reply_markup=keyboard.as_markup()
    )
    await state.set_state(ModerationState.waiting_for_review_action)
    await callback.answer()

async def start_recommendation_process(message: types.Message, state: FSMContext):
    await state.clear()
    
    all_cities = await get_all_cities()
    popular_cities = [city for city in PERSISTENT_CITIES if city in all_cities] or PERSISTENT_CITIES[:3]
    
    kb_builder = ReplyKeyboardBuilder()
    for city in popular_cities:
        kb_builder.button(text=city)
    kb_builder.button(text="🌆 Любой город")
    kb_builder.button(text="🔙 Назад")
    kb_builder.adjust(2)
    keyboard = kb_builder.as_markup(resize_keyboard=True)
    
    await message.answer(
        "🌍 В какой город вы планируете поехать?\n"
        "Выберите из популярных городов или напишите название любого города России:",
        reply_markup=keyboard
    )
    await state.set_state(RecommendationState.waiting_for_city)

@dp.message(lambda message: message.text == "🏨 Найти место для отдыха")
async def cmd_find_place(message: types.Message, state: FSMContext):
    await start_recommendation_process(message, state)

@dp.message(RecommendationState.waiting_for_city)
async def process_city_selection(message: types.Message, state: FSMContext):
    if message.text == "🔙 Назад":
        await return_to_main_menu(message, state)
        return
    
    city_input = message.text.strip()
    if city_input == "🌆 Любой город":
        city = "any"
        await message.answer("✅ Буду искать лучшие места для отдыха по всей России!")
    else:
        all_cities = await get_all_cities()
        city = next((c for c in all_cities if c.lower() == city_input.lower()), None)
        
        if not city:
            similar_cities = [c for c in all_cities if city_input.lower() in c.lower()]
            if similar_cities:
                city = similar_cities[0]
                await message.answer(f"✅ Выбран город: {city}")
            else:
                city = city_input
                await message.answer(f"ℹ️ Город '{city}' не найден в нашей базе, но я поищу подходящие места!")
        else:
            await message.answer(f"✅ Выбран город: {city}")
    
    await state.update_data(selected_city=city)
    
    popular_preferences = await get_popular_preferences(city if city != "any" else None)
    
    kb_builder = ReplyKeyboardBuilder()
    kb_builder.button(text="✏️ Описать мои предпочтения")
    kb_builder.button(text="⭐ Мне важен высокий рейтинг")
    
    for pref in popular_preferences[:4]:
        kb_builder.button(text=f"🔹 {pref}")
    
    kb_builder.button(text="🔙 Назад")
    kb_builder.adjust(2)
    keyboard = kb_builder.as_markup(resize_keyboard=True)
    
    await message.answer(
        "💬 Расскажите о ваших предпочтениях для отдыха:\n"
        "• Чем вы планируете заниматься?\n"
        "• С кем вы едете?\n"
        "• Какие важны удобства?\n"
        "• Есть ли особые пожелания?\n\n"
        "Вы можете написать свои пожелания в свободной форме или выбрать из популярных вариантов:",
        reply_markup=keyboard
    )
    await state.set_state(RecommendationState.waiting_for_preferences)

@dp.message(RecommendationState.waiting_for_preferences)
async def process_preferences(message: types.Message, state: FSMContext):
    if message.text == "🔙 Назад":
        await start_recommendation_process(message, state)
        return
    
    data = await state.get_data()
    city = data.get("selected_city", "any")
    user_preferences_text = message.text
    structured_preferences = {}
    
    if message.text == "✏️ Описать мои предпочтения":
        await message.answer("Пожалуйста, опишите ваши предпочтения для отдыха в свободной форме:")
        return
    elif message.text == "⭐ Мне важен высокий рейтинг":
        user_preferences_text = "места с высоким рейтингом и положительными отзывами"
        structured_preferences = {
            "required_amenities": [],
            "preferred_categories": [],
            "budget_range": "medium",
            "important_aspects": ["location", "service", "cleanliness"],
            "keywords": ["высокий рейтинг", "положительные отзывы"]
        }
    elif message.text.startswith("🔹 "):
        pref_text = message.text[3:].strip()
        user_preferences_text = pref_text
        user_id = message.from_user.id
        await save_user_preference(user_id, pref_text, city if city != "any" else None)
        
        try:
            if not is_initialized():
                await async_init_sdk(force=True)
            if not is_initialized():
                logger.warning("Не удалось инициализировать Yandex GPT для анализа предпочтений")
            else:
                structured_preferences = await extract_structured_preferences(pref_text)
        except Exception as e:
            logger.warning(f"Ошибка при анализе предпочтений: {e}")
    
    if not structured_preferences:
        if not is_initialized():
            await async_init_sdk(force=True)
        
        try:
            if not is_initialized():
                await async_init_sdk(force=True)
            
            structured_preferences = await extract_structured_preferences(user_preferences_text)
            if not structured_preferences or not isinstance(structured_preferences, dict):
                structured_preferences = {
                    "required_amenities": [],
                    "preferred_categories": ["hotel"],
                    "budget_range": "medium",
                    "important_aspects": [],
                    "keywords": []
                }
        except Exception as e:
            logger.warning(f"Ошибка при анализе предпочтений: {e}")
            structured_preferences = {
                "required_amenities": [],
                "preferred_categories": ["hotel"],
                "budget_range": "medium",
                "important_aspects": [],
                "keywords": []
            }
    
    await state.update_data(
        user_preferences=user_preferences_text,
        structured_preferences=structured_preferences
    )
    
    search_message = await message.answer(
        f"🔍 Ищу лучшие места для отдыха {f'в {city}' if city != 'any' else 'по России'}...\n"
        f"Ваши предпочтения: {user_preferences_text}\n"
        "Это может занять некоторое время, так как я анализирую отзывы и рейтинги мест..."
    )
    
    try:
        user_id = message.from_user.id
        if city == "any":
            hotels = await get_personalized_recommendations(
                user_id,
                structured_preferences,
                limit=MAX_RECOMMENDATIONS
            )
        else:
            hotels = await get_hotels_by_city_and_preferences(
                city,
                structured_preferences,
                limit=MAX_RECOMMENDATIONS
            )
        
        if len(hotels) < 1:
            total_hotels = get_total_hotels_count()
            last_update = get_last_update_date()
            
            await search_message.edit_text(
                f"⚠️ В базе недостаточно мест для ваших критериев.\n"
                f"Последнее обновление: {last_update}. Всего мест в базе: {total_hotels}\n"
                "Попробуйте изменить предпочтения или выбрать другой город."
            )
            
            kb_builder = ReplyKeyboardBuilder()
            kb_builder.button(text="🔄 Изменить предпочтения")
            kb_builder.button(text="🌍 Выбрать другой город")
            kb_builder.button(text="🔙 Назад")
            kb_builder.adjust(2)
            keyboard = kb_builder.as_markup(resize_keyboard=True)
            
            await message.answer("Что вы хотите сделать?", reply_markup=keyboard)
            return
    except Exception as e:
        logger.error(f"Ошибка при получении рекомендаций: {e}")
        await search_message.edit_text(
            "Произошла ошибка при поиске мест для отдыха.\n"
            "Пожалуйста, попробуйте позже или измените параметры поиска."
        )
        return
    
    await search_message.edit_text("Найдены подходящие места! Формирую рекомендации...")
    await show_recommendations(message, state, hotels, city, user_preferences_text, structured_preferences)

async def show_recommendations(message: types.Message, state: FSMContext, hotels, city, preferences, structured_preferences):
    response = "<b>Ваши персонализированные рекомендации:</b>\n\n"
    
    display_city = f"в {city}" if city != "any" else "по России"
    min_stars = structured_preferences.get("stars", 0)
    
    shown_hotels = []
    for i, hotel in enumerate(hotels[:MAX_RECOMMENDATIONS], 1):
        hotel_stars = hotel.get('stars', 0) or 0
        if min_stars > 0 and hotel_stars < min_stars:
            continue
        
        rating = hotel['rating'] if 'rating' in hotel else hotel.get('avg_rating', 4.0)
        rating_display = format_rating(rating)
        
        stars_display = "⭐" * hotel_stars if hotel_stars > 0 else "не указана"
        
        clean_name = clean_hotel_name(hotel['name'])
        
        reviews_summary = await get_hotel_reviews_summary(hotel['id'], clean_name)
        
        hotel_tags = get_hotel_tags(hotel['id'])
        
        relevant_tags = []
        required_amenities = structured_preferences.get("required_amenities", [])
        important_aspects = structured_preferences.get("important_aspects", [])
        keywords = structured_preferences.get("keywords", [])
        all_search_terms = set(required_amenities + important_aspects + keywords)
        
        for tag in hotel_tags:
            if any(term.lower() in tag.lower() for term in all_search_terms):
                relevant_tags.append(tag)
        
        tags_display = ""
        if relevant_tags:
            tags_display = "\n".join([f"✅ {tag}" for tag in relevant_tags[:3]]) + "\n"
        
        location_info = f"{hotel['city']}, {hotel['country']}"
        address_info = hotel.get('address', 'Адрес не указан')
        
        response += (
            f"{i}. <b>{clean_name}</b>\n"
            f"📍 {location_info}\n"
            f"🏠 Адрес: {address_info}\n"
            f"⭐ Количество звезд: {stars_display} ({hotel_stars}*)\n"
            f"🏠 Тип: {hotel['category']}\n"
            f"⭐ Рейтинг: {rating_display}\n\n"
            f"{tags_display}"
            f"📍 Расположение: {hotel.get('avg_location', 4.0):.1f}/5.0\n"
            f"🏠 Номер: {hotel.get('avg_room', 4.0):.1f}/5.0\n"
            f"🛎️ Обслуживание: {hotel.get('avg_service', 4.0):.1f}/5.0\n"
            f"🧹 Чистота: {hotel.get('avg_cleanliness', 4.0):.1f}/5.0\n"
            f"💭 {reviews_summary}\n\n"
        )
        
        shown_hotels.append(hotel)
        record_user_interaction(message.from_user.id, hotel['id'], 'viewed')
    
    if not shown_hotels:
        await message.answer(
            "Не удалось найти места, соответствующие вашим критериям.\n"
            "Попробуйте расширить предпочтения или выбрать другой город."
        )
        
        kb_builder = ReplyKeyboardBuilder()
        kb_builder.button(text="🔄 Изменить предпочтения")
        kb_builder.button(text="🌍 Выбрать другой город")
        kb_builder.button(text="🏠 Вернуться в меню")
        kb_builder.adjust(2)
        keyboard = kb_builder.as_markup(resize_keyboard=True)
        
        await message.answer("Что вы хотите сделать?", reply_markup=keyboard)
        return
    
    for hotel in shown_hotels:
        if hotel.get('image_url'):
            try:
                await message.answer_photo(
                    hotel['image_url'],
                    caption=f"Фото: {clean_hotel_name(hotel['name'])}",
                    reply_markup=types.ReplyKeyboardRemove()
                )
                await asyncio.sleep(0.5)
            except Exception as e:
                logger.warning(f"Не удалось отправить фото отеля {hotel['name']}: {e}")
    
    kb_builder = ReplyKeyboardBuilder()
    kb_builder.button(text="👎 Нужны другие варианты")
    kb_builder.button(text="🔄 Начать новый поиск")
    kb_builder.button(text="🔙 Назад")
    kb_builder.adjust(2)
    keyboard = kb_builder.as_markup(resize_keyboard=True)
    
    await message.answer(
        response + f"\n<i>Эти рекомендации подобраны специально для вас на основе ваших предпочтений: {preferences}</i>",
        parse_mode="HTML",
        reply_markup=keyboard
    )
    
    await state.update_data(
        shown_hotels=shown_hotels,
        city=city,
        preferences=preferences,
        structured_preferences=structured_preferences
    )
    await state.set_state(RecommendationState.waiting_for_feedback)

@dp.message(RecommendationState.waiting_for_feedback)
async def process_feedback(message: types.Message, state: FSMContext):
    data = await state.get_data()
    shown_hotels = data.get("shown_hotels", [])
    
    if not shown_hotels:
        await message.answer("Ошибка: не найдены ранее показанные места. Начните поиск заново.")
        await return_to_main_menu(message, state)
        return
    
    if message.text == "👎 Нужны другие варианты":
        for hotel in shown_hotels:
            record_user_interaction(message.from_user.id, hotel['id'], 'disliked')
        
        user_id = message.from_user.id
        city = data.get("city", "any")
        structured_preferences = data.get("structured_preferences", {})
        
        try:
            if city == "any":
                new_hotels = await get_personalized_recommendations(
                    user_id,
                    structured_preferences,
                    limit=MAX_RECOMMENDATIONS
                )
            else:
                new_hotels = await get_hotels_by_city_and_preferences(
                    city,
                    structured_preferences,
                    limit=MAX_RECOMMENDATIONS
                )
            
            if not new_hotels:
                await message.answer(
                    "Не удалось найти другие варианты по вашим критериям.\n"
                    "Попробуйте расширить предпочтения или выбрать другой город."
                )
                return
            
            await show_recommendations(message, state, new_hotels, city, data.get("preferences", ""), structured_preferences)
        except Exception as e:
            logger.error(f"Ошибка при получении новых рекомендаций: {e}")
            await message.answer(
                "Произошла ошибка при поиске новых вариантов.\n"
                "Пожалуйста, попробуйте позже или измените параметры поиска."
            )
    
    elif message.text == "🔄 Начать новый поиск":
        await start_recommendation_process(message, state)
    
    elif message.text == "🔙 Назад":
        await return_to_main_menu(message, state)
    
    else:
        await message.answer(
            "Пожалуйста, выберите один из вариантов ниже:",
            reply_markup=types.ReplyKeyboardMarkup(
                keyboard=[
                    [types.KeyboardButton(text="👎 Нужны другие варианты")],
                    [types.KeyboardButton(text="🔄 Начать новый поиск")],
                    [types.KeyboardButton(text="🔙 Назад")]
                ],
                resize_keyboard=True
            )
        )

async def get_hotel_reviews_summary(hotel_id, hotel_name):
    try:
        cache_key = f"review_summary_{hotel_id}"
        cached_summary = cache_manager.get(cache_key)
        if cached_summary:
            return cached_summary
        
        reviews = get_reviews_by_hotel(hotel_id, limit=5)
        if not reviews:
            return "Отзывы об этом месте пока отсутствуют."
        
        if not is_initialized():
            await async_init_sdk(force=True)
        if not is_initialized():
            logger.warning("Не удалось инициализировать Yandex GPT для суммаризации отзывов")
        
        avg_location = 0
        avg_room = 0
        avg_service = 0
        avg_cleanliness = 0
        count_location = 0
        count_room = 0
        count_service = 0
        count_cleanliness = 0
        total_rating = 0
        total_reviews = len(reviews)
        
        for review in reviews:
            rating = review.get('rating', 3.0)
            total_rating += rating
            
            if review.get('location', 0) > 0:
                avg_location += review['location']
                count_location += 1
            if review.get('room', 0) > 0:
                avg_room += review['room']
                count_room += 1
            if review.get('service', 0) > 0:
                avg_service += review['service']
                count_service += 1
            if review.get('cleanliness', 0) > 0:
                avg_cleanliness += review['cleanliness']
                count_cleanliness += 1
        
        avg_location = avg_location / count_location if count_location > 0 else 4.0
        avg_room = avg_room / count_room if count_room > 0 else 4.0
        avg_service = avg_service / count_service if count_service > 0 else 4.0
        avg_cleanliness = avg_cleanliness / count_cleanliness if count_cleanliness > 0 else 4.0
        avg_rating = total_rating / total_reviews if total_reviews > 0 else 4.0
        
        try:
            if not is_initialized():
                await async_init_sdk(force=True)
            if not is_initialized():
                raise Exception("Yandex GPT не инициализирован")
            
            summary = await summarize_reviews(reviews, hotel_name)
            
            summary = summary.strip()
            prefixes_to_remove = ["Ответ:", "Бот:", "Ассистент:", "Суммаризация:", "Кратко:", "Итог:"]
            for prefix in prefixes_to_remove:
                if summary.lower().startswith(prefix.lower()):
                    summary = summary[len(prefix):].strip()
                    break
            
            if len(summary) > 200:
                last_period = summary[:200].rfind('.')
                if last_period > 50:
                    summary = summary[:last_period+1]
                else:
                    summary = summary[:197] + '...'
            
            cache_manager.set(cache_key, summary, ttl=CACHE_DURATION * 2)
            return summary
        except Exception as e:
            logger.warning(f"Ошибка при суммаризации отзывов для отеля {hotel_id}: {e}")
            
            avg_rating = sum(r.get("rating", 3) for r in reviews) / len(reviews)
            positive = sum(1 for r in reviews if r.get("rating", 0) >= 4)
            negative = sum(1 for r in reviews if r.get("rating", 0) <= 2)
            
            summary = f"Отзывы о '{hotel_name}': "
            if avg_rating >= 4.5:
                summary += "в основном восторженные. "
            elif avg_rating >= 4.0:
                summary += "преимущественно положительные. "
            elif avg_rating >= 3.0:
                summary += "отзывы разнообразные. "
            else:
                summary += "многие посетители недовольны. "
            
            cache_manager.set(cache_key, summary, ttl=CACHE_DURATION)
            return summary
    except Exception as e:
        logger.error(f"Критическая ошибка получения суммаризации для отеля {hotel_id}: {e}")
        return "Не удалось получить краткое описание отзывов."

@dp.message(StateFilter(None))
async def handle_message(message: types.Message, state: FSMContext):
    menu_options = [
        "🏨 Найти место для отдыха", "⭐ Оставить отзыв", "🔙 Назад",
        "🔄 Начать новый поиск", "📊 Статистика",
        "🎯 Выбрать категории", "🏨 Отели", "🏠 Апартаменты", "🌟 Курорты", "🛏️ Хостелы",
        "👎 Нужны другие варианты", 
        "✏️ Описать мои предпочтения", "⭐ Мне важен высокий рейтинг",
        "🏘️ Любой город", "🌆 Любой город", "🔄 Изменить предпочтения", "🌍 Выбрать другой город",
        "🔹 ", "✅ Одобрить", "❌ Отклонить", "Сегодня", "Неделя", "Месяц", "Все время"
    ]
    
    if any(message.text.startswith(opt) for opt in menu_options) or message.text in menu_options:
        return
    
    cache_key = f"llm_response_{message.from_user.id}_{hashlib.md5(message.text.encode()).hexdigest()}"
    cached_response = cache_manager.get(cache_key)
    if cached_response:
        answer = cached_response
    else:
        if not is_initialized():
            await async_init_sdk(force=True)
        if not is_initialized():
            logger.warning("Не удалось инициализировать Yandex GPT для обработки сообщения")
        
        try:
            if not is_initialized():
                await async_init_sdk(force=True)
            
            prompt = (
                f"Пользователь спрашивает: \"{message.text}\"\n"
                "Ваша задача - помочь с подбором мест для отдыха в России. "
                "Если вопрос не связан с поиском мест для отдыха, вежливо предложите воспользоваться кнопками меню."
            )
            
            answer = await generate_response(prompt)
            
            if len(message.text) > 10 and not any(x in message.text.lower() for x in ["привет", "здравствуй", "пока", "до свидания"]):
                cache_manager.set(cache_key, answer, ttl=CACHE_DURATION)
        except Exception as e:
            logger.error(f"Yandex GPT error: {e}")
            error_str = str(e).lower()
            if any(keyword in error_str for keyword in ["region", "country", "territory", "403", "401", "unauthorized", "forbidden"]):
                answer = "Извините, функция свободного общения временно недоступна. Пожалуйста, используйте кнопки меню для поиска мест отдыха."
            else:
                answer = "Извините, сейчас я не могу ответить. Попробуйте воспользоваться кнопками меню."
    
    kb_builder = ReplyKeyboardBuilder()
    kb_builder.button(text="🔙 Назад")
    kb_builder.adjust(1)
    keyboard = kb_builder.as_markup(resize_keyboard=True)
    
    try:
        await message.answer(answer, reply_markup=keyboard)
    except TelegramBadRequest as e:
        if "message is too long" in str(e).lower():
            chunks = [answer[i:i+4000] for i in range(0, len(answer), 4000)]
            for i, chunk in enumerate(chunks):
                if i < len(chunks) - 1:
                    await message.answer(chunk)
                else:
                    await message.answer(chunk, reply_markup=keyboard)
        else:
            await message.answer("Извините, произошла ошибка при отправке ответа.", reply_markup=keyboard)

async def run_background_parser_with_logging(full_update=False):
    try:
        logger.info(f"Запускаем {'полное' if full_update else 'инкрементальное'} обновление в фоновом режиме...")
        new_reviews_count = await run_background_parser(full_update=full_update)
        logger.info(f"Фоновое обновление завершено. Обработано отзывов: {new_reviews_count}")
    except Exception as e:
        logger.error(f"Ошибка при фоновом обновлении: {e}")
        logger.exception("Детали ошибки фонового обновления:")
        logger.warning("Продолжаем работу с существующими данными")

async def shutdown(signal, loop):
    logger.info(f"Получен сигнал завершения {signal.name}...")
    
    tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    [task.cancel() for task in tasks]
    
    logger.info(f"Отменяются {len(tasks)} незавершенных задач")
    await asyncio.gather(*tasks, return_exceptions=True)
    
    try:
        if scheduler.state != 0:
            scheduler.shutdown()
            logger.info("Планировщик остановлен")
    except Exception as e:
        logger.error(f"Ошибка при остановке планировщика: {e}")
    
    await bot.session.close()
    logger.info("Сессия бота закрыта")

async def main():
    global background_parser_task
    loop = asyncio.get_running_loop()
    signals = (signal.SIGHUP, signal.SIGTERM, signal.SIGINT)
    for s in signals:
        loop.add_signal_handler(
            s, lambda s=s: asyncio.create_task(shutdown(s, loop))
        )

    init_db()
    os.makedirs("data", exist_ok=True)
    
    total_hotels = get_total_hotels_count()
    last_update_date = get_last_update_date()
    
    logger.info(f"Текущее состояние базы: всего отелей - {total_hotels}, последнее обновление - {last_update_date}")
    
    initial_full_update = False
    if total_hotels == 0:
        logger.info("База данных пустая. Запускаем полное обновление...")
        initial_full_update = True
    elif last_update_date and (datetime.now() - datetime.strptime(last_update_date, '%Y-%m-%d')).days > 1:
        logger.info(f"База давно не обновлялась (последнее обновление: {last_update_date}). Запускаем полное обновление...")
        initial_full_update = True
    
    logger.info("Попытка инициализации Yandex GPT SDK...")
    if YC_FOLDER_ID and YC_API_KEY:
        try:
            init_result = await async_init_sdk()
            if init_result:
                logger.info("Yandex GPT SDK успешно инициализирован при запуске приложения")
            else:
                logger.warning("Не удалось инициализировать Yandex GPT SDK при запуске приложения")
        except Exception as e:
            logger.error(f"Ошибка при инициализации Yandex GPT SDK: {e}")
    else:
        logger.warning("Переменные YC_FOLDER_ID или YC_API_KEY не установлены. Функционал Yandex GPT будет ограничен.")
    
    asyncio.create_task(run_background_parser_with_logging(full_update=initial_full_update))
    logger.info("Бот запущен и готов обрабатывать сообщения. Обновление данных происходит в фоновом режиме.")
    
    scheduler.add_job(
        lambda: asyncio.create_task(run_background_parser_with_logging(full_update=False)),
        IntervalTrigger(hours=PARSE_INTERVAL),
        misfire_grace_time=300,
        id="background_parser_job"
    )
    scheduler.start()
    logger.info(f"Планировщик запущен. Следующее инкрементальное обновление через {PARSE_INTERVAL} часов")
    
    try:
        await dp.start_polling(bot)
    finally:
        logger.info("Бот остановлен")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Получен сигнал прерывания, завершаем работу...")
    except Exception as e:
        logger.exception(f"Критическая ошибка: {e}")