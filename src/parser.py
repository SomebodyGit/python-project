import logging
import requests
from bs4 import BeautifulSoup
import time
import random
import asyncio
import re
from urllib.parse import urljoin, urlparse, parse_qs
import json
import sqlite3
from datetime import datetime, timedelta
import aiohttp
import hashlib
from collections import defaultdict, Counter
from database import (
    save_hotel_from_parser,
    get_hotel_by_url,
    update_hotel_rating,
    get_last_review_date,
    save_review_from_parser,
    get_db_connection,
    parse_review_date
)
from config import PARSE_INTERVAL
logger = logging.getLogger(__name__)

BASE_URL = "https://saletur.ru"
REVIEWS_PATH = "/%D0%A0%D0%BE%D1%81%D1%81%D0%B8%D1%8F/otzyv/"
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
    'Accept-Language': 'ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
    'Connection': 'keep-alive',
}
REQUEST_TIMEOUT = 15
RATING_MIN = 0.0
RATING_MAX = 5.0
MAX_PAGES_BACKGROUND = 13013
MAX_REVIEWS_BACKGROUND = 200000
SAVE_EVERY_PAGES = 1
STOP_ON_EXISTING_REVIEWS_COUNT = 5

BACKGROUND_PARSER_RUNNING = False
LAST_BATCH_PROCESSED = 0
FETCHED_FULL_TEXT_URLS = set()
VISITED_URLS = set()
MERGED_MAP = {}
RATING_CANDIDATES_MAP = defaultdict(list)
SKIPPED_HEADER_COUNT = 0
ANOMALIES_EXAMPLES = []
PROBLEM_COUNTERS = Counter()
TOTAL_CANDIDATES = 0
PAGE_NO = 0

def safe_text(el):
    if not el:
        return ""
    return el.get_text(" ", strip=True)

def is_valid_rating_number(x):
    try:
        v = float(x)
        return RATING_MIN <= v <= RATING_MAX
    except Exception:
        return False

def parse_stars_from_element(el):
    if not el:
        return None
    classes = el.get('class', [])
    for c in classes:
        m = re.match(r'vl(\d+)', c)
        if m:
            try:
                return int(m.group(1))
            except:
                pass
    txt = el.get_text(" ", strip=True)
    m2 = re.search(r'(\d+)\s*зв', txt)
    if m2:
        try:
            return int(m2.group(1))
        except:
            pass
    return None

def extract_rating_from_sibling_strict(sib):
    if not sib:
        return None
    candidates = sib.find_all(string=True)
    for t in candidates:
        s = t.strip()
        if re.fullmatch(r'\d+(?:[.,]\d+)?', s):
            s2 = s.replace(',', '.')
            if is_valid_rating_number(s2):
                return float(s2)
    elems = sib.find_all(['div', 'span', 'b', 'strong'], limit=12)
    for e in elems:
        txt = e.get_text(" ", strip=True)
        m = re.search(r'(\d+(?:[.,]\d+)?)', txt)
        if m:
            v = m.group(1).replace(',', '.')
            if is_valid_rating_number(v):
                return float(v)
    return None

def extract_rating_from_fulltext(fulltext):
    if not fulltext:
        return None
    m = re.search(r'Общая оценка отеля[:\s]*([0-9]+(?:[.,][0-9]+)?)', fulltext, flags=re.IGNORECASE)
    if m:
        candidate = m.group(1).replace(',', '.')
        if is_valid_rating_number(candidate):
            return float(candidate)
    m2 = re.search(r'Общая оценка[:\s]*([0-9]+(?:[.,][0-9]+)?)', fulltext, flags=re.IGNORECASE)
    if m2:
        candidate = m2.group(1).replace(',', '.')
        if is_valid_rating_number(candidate):
            return float(candidate)
    return None

def extract_hotel_name_from_fulltext(fulltext):
    if not fulltext:
        return None
    m = re.search(r'Название[:\s]*([^<>\r\n]+?)\s+Адрес[:\s]', fulltext)
    if m:
        name = m.group(1).strip()
        name = re.sub(r'\s+', ' ', name)
        return name
    return None

def extract_subratings_from_fulltext(fulltext):
    labels = {
        'Расположение': 0.0,
        'Номер': 0.0,
        'Обслуживание': 0.0,
        'Чистота': 0.0
    }
    if not fulltext:
        return labels
    for lab in labels.keys():
        try:
            pat = rf'{lab}[:\s]*([0-9]+(?:[.,][0-9]+)?)'
            m = re.search(pat, fulltext, flags=re.IGNORECASE)
            if m:
                val = m.group(1).replace(',', '.')
                if is_valid_rating_number(val):
                    labels[lab] = float(val)
        except Exception:
            continue
    return labels

async def extract_subratings_from_soup(soup):
    labels = {
        'Расположение': 0.0,
        'Номер': 0.0,
        'Обслуживание': 0.0,
        'Чистота': 0.0
    }
    if not soup:
        return labels
    
    container = soup.find('div', class_='mark_place') or soup.find(attrs={'itemprop': 'description'}) or soup
    for lab in labels.keys():
        try:
            found = False
            candidates = container.find_all(text=lambda s: isinstance(s, str) and lab in s)
            if candidates:
                for t in candidates:
                    parent = t.parent
                    if not parent:
                        continue
                    span = parent.find('span', class_='mark')
                    if span and span.get_text(strip=True):
                        val = span.get_text(strip=True).replace(',', '.')
                        if re.fullmatch(r'[0-9]+(?:[.,][0-9]+)?', val):
                            labels[lab] = float(val)
                            found = True
                            break
                    
                    meta = parent.find('meta', attrs={'itemprop': 'ratingValue'})
                    if meta and meta.get('content'):
                        val = meta.get('content').strip().replace(',', '.')
                        if is_valid_rating_number(val):
                            labels[lab] = float(val)
                            found = True
                            break
                    
                    text_right = ''
                    nxt = t.next_element
                    while nxt and len(text_right) < 60:
                        if isinstance(nxt, str):
                            text_right += nxt.strip()
                        elif getattr(nxt, 'name', None) == 'span' and 'mark' in (nxt.get('class') or []):
                            text_right += nxt.get_text(strip=True)
                        nxt = nxt.next_element
                    m = re.search(r'([0-9]+(?:[.,][0-9]+)?)', text_right)
                    if m:
                        val = m.group(1).replace(',', '.')
                        if is_valid_rating_number(val):
                            labels[lab] = float(val)
                            found = True
                            break
                if found:
                    continue
            
            tags = container.find_all(attrs={'itemprop': 'tag'})
            for tag in tags:
                txt = tag.get_text(" ", strip=True)
                if lab in txt:
                    meta = tag.find('meta', attrs={'itemprop': 'ratingValue'})
                    if meta and meta.get('content'):
                        val = meta.get('content').strip().replace(',', '.')
                        if is_valid_rating_number(val):
                            labels[lab] = float(val)
                            found = True
                            break
            
            if not found:
                html_text = container.get_text(" ", strip=True)
                m = re.search(rf'{lab}[:\s]*([0-9]+(?:[.,][0-9]+)?)', html_text, flags=re.IGNORECASE)
                if m:
                    val = m.group(1).replace(',', '.')
                    if is_valid_rating_number(val):
                        labels[lab] = float(val)
        except Exception as e:
            logger.warning(f"Ошибка при извлечении подоценки {lab}: {e}")
            continue
    return labels

async def get_full_review_text_async(session, url, headers):
    if not url or not url.startswith('http'):
        logger.warning(f"Некорректный URL для получения полного текста: {url}")
        return None, {}
    if url in FETCHED_FULL_TEXT_URLS:
        logger.debug(f"Текст отзыва уже загружен для URL: {url}")
        return None, {}
    try:
        logger.debug(f"Получение полного текста отзыва: {url}")
        async with session.get(url, headers=headers, timeout=REQUEST_TIMEOUT) as response:
            response.raise_for_status()
            text = await response.text()
            soup = BeautifulSoup(text, 'html.parser')
            
            subratings = await extract_subratings_from_soup(soup)
            
            review_container = soup.find('div', class_='tourBlock') or soup.find('div', id='tourContent')
            if review_container:
                text = review_container.get_text(" ", strip=True)
                for marker in ["Ответить на отзыв", "Этот отзыв является субъективным мнением", "Добавить отзыв", "Все отзывы"]:
                    if marker in text:
                        text = text.split(marker)[0].strip()
                text = re.sub(r'\s+', ' ', text).strip()
                if len(text) > 80:
                    FETCHED_FULL_TEXT_URLS.add(url)
                    return text, subratings
            
            review_body = soup.find('div', itemprop='reviewBody') or soup.select_one('div[itemprop="reviewBody"]')
            if review_body:
                text = review_body.get_text(" ", strip=True)
                for marker in ["Ответить на отзыв", "Этот отзыв является субъективным мнением"]:
                    if marker in text:
                        text = text.split(marker)[0].strip()
                FETCHED_FULL_TEXT_URLS.add(url)
                return re.sub(r'\s+', ' ', text).strip(), subratings
            
            text_candidates = soup.find_all(string=re.compile(r'Общая оценка', re.IGNORECASE))
            if text_candidates:
                for t in text_candidates:
                    parent = t.parent
                    if parent:
                        big = parent.get_text(" ", strip=True)
                        big = re.sub(r'\s+', ' ', big).strip()
                        if len(big) > 80:
                            FETCHED_FULL_TEXT_URLS.add(url)
                            return big, subratings
            
            FETCHED_FULL_TEXT_URLS.add(url)
            return None, subratings
    except Exception as e:
        logger.error(f"Ошибка при получении полного текста отзыва {url}: {e}")
        FETCHED_FULL_TEXT_URLS.add(url)
        return None, {}

def find_next_page(soup, current_url):
    a = soup.find('a', rel='next')
    if a and a.get('href'):
        return urljoin(current_url, a['href'])
    
    try:
        cur_qs = parse_qs(urlparse(current_url).query)
        current_page = int(cur_qs.get('page', ['1'])[0])
    except Exception:
        current_page = 1
    
    candidate_pages = {}
    for a in soup.find_all('a', href=True):
        href = a['href']
        full = urljoin(current_url, href)
        p = urlparse(full)
        q = parse_qs(p.query)
        if 'page' in q:
            try:
                num = int(q['page'][0])
            except Exception:
                continue
            if num > current_page:
                if num not in candidate_pages:
                    candidate_pages[num] = full
                txt = a.get_text(strip=True)
                if txt in ('›', '»', '>', 'Следующая', 'След.','Вперёд','Вперед'):
                    candidate_pages[num] = full
    
    if candidate_pages:
        next_num = min(candidate_pages.keys())
        return candidate_pages[next_num]
    
    link_text_candidates = ['Следующая', 'След.', 'Вперёд', 'Вперед', '›', '»', '>']
    for text in link_text_candidates:
        a = soup.find('a', string=lambda s: isinstance(s, str) and text in s)
        if a and a.get('href'):
            return urljoin(current_url, a['href'])
    
    pag = soup.find(
        class_=lambda x: isinstance(x, str) and any(k in x.lower() for k in ('pagination', 'pager', 'nav'))
    )
    if pag:
        anchors = pag.find_all('a', href=True)
        for a in anchors:
            href = a['href']
            if '/otzyv/' in href and re.search(r'index\d+\.htm', href):
                if a.get_text(strip=True) and re.search(r'›|»|След', a.get_text()):
                    return urljoin(current_url, href)
        for a in anchors[::-1]:
            href = a['href']
            if '/otzyv/' in href and re.search(r'index\d+\.htm', href):
                return urljoin(current_url, href)
    
    anchors = soup.find_all('a', href=True)
    for a in anchors:
        href = a['href']
        if re.search(r'/otzyv/index\d+\.htm', href):
            target = urljoin(current_url, href)
            if target != current_url:
                return target
    
    return None

def find_first_page(soup, current_url):
    for a in soup.find_all('a', href=True):
        href = a['href']
        full_url = urljoin(current_url, href)
        
        if 'page=1' in href or 'page%3D1' in href:
            return full_url
        
        if re.search(r'index1\.htm', href):
            return full_url
    
    parsed_url = urlparse(current_url)
    path = parsed_url.path
    
    if '/otzyv/' in path:
        if re.search(r'index\d+\.htm', path):
            new_path = re.sub(r'index\d+\.htm', 'index1.htm', path)
            return urljoin(BASE_URL, new_path)
        
        query_params = parse_qs(parsed_url.query)
        query_params['page'] = ['1']
        new_query = '&'.join([f"{k}={v[0]}" for k, v in query_params.items()])
        return f"{parsed_url.scheme}://{parsed_url.netloc}{parsed_url.path}?{new_query}"
    
    return None

def make_key_for_record(r):
    snippet = (r.get('brief_text') or r.get('full_text') or '')[:120]
    if r.get('full_review_url'):
        return r['full_review_url']
    return f"{r.get('author','')}|{r.get('date','')}|{snippet}"

def choose_canonical(existing, new):
    def text_len(x):
        return max(len(x.get('full_text') or ''), len(x.get('brief_text') or ''))
    
    canonical = existing if text_len(existing) >= text_len(new) else new
    canonical = canonical.copy()
    
    for field in ['hotel_name','hotel_url','hotel_image','hotel_stars','brief_text','full_review_url','full_text','author','date',
                 'location','room','service','cleanliness']:
        if not canonical.get(field) and (existing.get(field) or new.get(field)):
            canonical[field] = existing.get(field) or new.get(field)
    
    rating_candidates = []
    for cand in (existing, new):
        if cand.get('full_text'):
            rf = extract_rating_from_fulltext(cand.get('full_text'))
            if rf is not None and is_valid_rating_number(rf):
                rating_candidates.append(float(rf))
        rfield = cand.get('rating')
        if rfield is not None and rfield != 0 and is_valid_rating_number(rfield):
            rating_candidates.append(float(rfield))
    
    return canonical, rating_candidates

def median_from_list(lst):
    if not lst:
        return None
    lst = sorted(lst)
    mid = len(lst)//2
    return lst[mid]

async def parse_hotel_info_async(session, hotel_url, headers):
    try:
        logger.info(f"Парсинг информации об отеле: {hotel_url}")
        async with session.get(hotel_url, headers=headers, timeout=REQUEST_TIMEOUT) as response:
            response.raise_for_status()
            text = await response.text()
            soup = BeautifulSoup(text, 'html.parser')
            
            address_data = {
                "streetAddress": "",
                "addressLocality": "",
                "addressCountry": "Россия"
            }
            
            street_address_meta = soup.find('meta', itemprop='streetAddress')
            if street_address_meta and street_address_meta.get('content'):
                address_data["streetAddress"] = street_address_meta['content'].strip()
            
            address_locality_meta = soup.find('meta', itemprop='addressLocality')
            if address_locality_meta and address_locality_meta.get('content'):
                address_data["addressLocality"] = address_locality_meta['content'].strip()
            
            address_country_meta = soup.find('meta', itemprop='addressCountry')
            if address_country_meta and address_country_meta.get('content'):
                address_data["addressCountry"] = address_country_meta['content'].strip()
            
            if not address_data["addressLocality"]:
                breadcrumbs = soup.find('span', id='breadcrumbs')
                if breadcrumbs:
                    city_elements = breadcrumbs.find_all('span', itemprop='name')
                    if len(city_elements) >= 2:
                        address_data["addressLocality"] = city_elements[1].get_text(strip=True)
            
            if not address_data["addressLocality"]:
                path_parts = urlparse(hotel_url).path.split('/')
                for part in path_parts:
                    if part and part != 'hotel' and '%D0%' not in part:
                        try:
                            from urllib.parse import unquote
                            decoded = unquote(part)
                            if decoded and len(decoded) > 2 and not decoded.lower().startswith('http'):
                                address_data["addressLocality"] = decoded
                                break
                        except:
                            pass
            
            if not address_data["addressLocality"]:
                address_data["addressLocality"] = "Москва"
            
            if not address_data["streetAddress"]:
                address_data["streetAddress"] = f"{address_data['addressLocality']}, {address_data['addressCountry']}"
            
            hotel_name = ""
            h1_element = soup.find('div', class_='title5')
            if h1_element:
                h1_element = h1_element.find('h1')
            if not h1_element:
                h1_element = soup.find('h1', class_='h-title') or soup.find('h1')
            if h1_element:
                hotel_name = h1_element.get_text(strip=True)
                hotel_name = re.sub(r'<[^>]+>', '', hotel_name)
                hotel_name = re.sub(r'\s*\d+\*?\s*$', '', hotel_name).strip()
            
            if not hotel_name or len(hotel_name) < 3:
                title_tag = soup.find('title')
                if title_tag:
                    title_text = title_tag.get_text(strip=True)
                    match = re.search(r'^(.*?)\s*(\(|\-|—|:)\s*.*?$', title_text)
                    if match:
                        hotel_name = match.group(1).strip()
                    else:
                        hotel_name = title_text
            
            stars = 0
            star_element = soup.find(class_=lambda x: x and 'hotel-rating' in x.lower())
            if star_element:
                stars_text = star_element.get_text(strip=True)
                match = re.search(r'(\d+)', stars_text)
                if match:
                    try:
                        stars = int(match.group(1))
                    except:
                        pass
            
            if stars == 0:
                stars_text = soup.find(string=re.compile(r'\d+\s*звезд|⭐{1,5}'))
                if stars_text:
                    match = re.search(r'(\d+)', stars_text)
                    if match:
                        stars = int(match.group(1))
            
            if stars == 0:
                url_path = urlparse(hotel_url).path.lower()
                match = re.search(r'(\d+)\-zvezd', url_path)
                if match:
                    stars = int(match.group(1))
            
            stars = max(0, min(5, stars))
            description = ""
            h_tag = soup.find(lambda t: t.name in ["h1", "h2", "h3"] and t.get_text(strip=True) and "Описание отеля" in t.get_text(strip=True))
            desc_fragment = ""
            if h_tag:
                next_elements = []
                for sibling in h_tag.find_next_siblings():
                    if sibling.name in ['h1', 'h2', 'h3'] and sibling.get_text(strip=True):
                        break
                    if sibling.name in ['p', 'div', 'section', 'ul', 'ol']:
                        next_elements.append(sibling)
                    if len(next_elements) > 10:
                        break
                if next_elements:
                    content_parts = []
                    for elem in next_elements:
                        text = elem.get_text("\n", strip=True)
                        if text and len(text) > 20:
                            content_parts.append(text)
                    if content_parts:
                        desc_fragment = "\n".join(content_parts)
            
            if not desc_fragment:
                main_containers = soup.select(".hotel-desc, .description, #description, .hotel-info")
                for container in main_containers:
                    desc_fragment = container.get_text("\n", strip=True)
                    if desc_fragment and len(desc_fragment) > 100:
                        break
            
            if not desc_fragment:
                desc_section = soup.find('a', attrs={'name': 'desc'})
                if desc_section:
                    desc_content = desc_section.find_next(['div', 'section', 'p'])
                    if desc_content:
                        desc_fragment = desc_content.get_text("\n", strip=True)
            
            if not desc_fragment:
                review_section = soup.find('div', itemprop='review')
                if review_section:
                    desc_fragment = review_section.get_text("\n", strip=True)
            
            additional_info = []
            airport_text = ""
            beach_text = ""
            for section in soup.find_all(['div', 'p', 'span']):
                text = section.get_text(strip=True)
                if "До аэропорта" in text or re.search(r"до аэропорт", text, re.I):
                    airport_text = text
                if "До пляжа" in text or re.search(r"до пляж", text, re.I):
                    beach_text = text
            
            if airport_text:
                additional_info.append(airport_text)
            if beach_text:
                additional_info.append(beach_text)
            
            room_types = []
            room_section = None
            room_headers = soup.find_all(lambda t: t.name in ["h2", "h3"] and ("Номера" in t.get_text(strip=True) or "Типы номеров" in t.get_text(strip=True)))
            if room_headers:
                room_section = room_headers[0].find_next_sibling(['div', 'section', 'ul'])
                if room_section:
                    room_text = room_section.get_text("\n", strip=True)
                    room_types = [line.strip() for line in room_text.splitlines() if line.strip() and len(line.strip()) > 20]
            
            if room_types:
                additional_info.append("Типы номеров:")
                additional_info.extend(room_types[:5])
            
            services = []
            services_section = None
            service_headers = soup.find_all(lambda t: t.name in ["h2", "h3"] and ("В отеле" in t.get_text(strip=True) or "Услуги" in t.get_text(strip=True) or "Инфраструктура" in t.get_text(strip=True)))
            if service_headers:
                services_section = service_headers[0].find_next_sibling(['div', 'section', 'ul'])
                if services_section:
                    services_text = services_section.get_text("\n", strip=True)
                    services = [line.strip() for line in services_text.splitlines() if line.strip() and len(line.strip()) > 20]
            
            if services:
                additional_info.append("Услуги отеля:")
                additional_info.extend(services[:10])
            
            treatment_methods = []
            treatment_section = None
            treatment_headers = soup.find_all(lambda t: t.name in ["h2", "h3"] and ("Лечение" in t.get_text(strip=True) or "Методы лечения" in t.get_text(strip=True)))
            if treatment_headers:
                treatment_section = treatment_headers[0].find_next_sibling(['div', 'section', 'ul'])
                if treatment_section:
                    treatment_text = treatment_section.get_text("\n", strip=True)
                    treatment_methods = [line.strip() for line in treatment_text.splitlines() if line.strip() and len(line.strip()) > 30]
            
            if treatment_methods:
                additional_info.append("Методы лечения:")
                additional_info.extend(treatment_methods[:10])
            
            beach_info = ""
            beach_section = None
            beach_headers = soup.find_all(lambda t: t.name in ["h2", "h3"] and ("Пляж" in t.get_text(strip=True) or "Пляжная зона" in t.get_text(strip=True)))
            if beach_headers:
                beach_section = beach_headers[0].find_next_sibling(['div', 'section', 'p'])
                if beach_section:
                    beach_info = beach_section.get_text(" ", strip=True)
            
            if beach_info and len(beach_info) > 30:
                additional_info.append("Пляж:")
                additional_info.append(beach_info)
            
            description_parts = []
            if desc_fragment:
                description_parts.append(desc_fragment)
            if additional_info:
                description_parts.append("\n".join(additional_info))
            if not description_parts:
                meta_desc = soup.find('meta', attrs={'name': 'description'})
                if meta_desc and meta_desc.get('content'):
                    description_parts.append(meta_desc.get('content'))
            
            description = "\n".join(description_parts).strip()
            
            description = re.sub(r'\s+', ' ', description).strip()
            description = re.sub(r'Авиабилеты.*?руб\.', '', description).strip()
            description = re.sub(r'Гостиница.*?расположения\.', '', description).strip()
            description = re.sub(r'На нашем сайте.*?\.', '', description).strip()
            
            if len(description) > 1000:
                description = description[:997] + "..."
            
            category = "hotel"
            if hotel_name:
                hotel_name_lower = hotel_name.lower()
                if any(word in hotel_name_lower for word in ["апартаменты", "апарт", "апарт-отель", "апартамент", "апарт-комплекс"]):
                    category = "apartment"
                elif "хостел" in hotel_name_lower:
                    category = "hostel"
                elif any(word in hotel_name_lower for word in ["курорт", "resort", "спа", "spa", "санаторий", "пансионат", "база отдыха"]):
                    category = "resort"
            
            image_url = ""
            og_image = soup.find('meta', property='og:image')
            if og_image and og_image.get('content'):
                image_url = og_image['content']
            else:
                main_image = soup.find('div', class_='h-cnt-img-main')
                if main_image:
                    img = main_image.find('img')
                    if img and img.get('src'):
                        image_url = img['src']
            
            if not image_url.startswith(('http://', 'https://')):
                image_url = urljoin(BASE_URL, image_url)
            
            avg_rating = 4.0
            rating_element = soup.find('div', class_='h-cnt-right-rate-val')
            if rating_element:
                rating_text = rating_element.get_text(strip=True)
                match = re.search(r'([\d\.]+)', rating_text)
                if match and is_valid_rating_number(match.group(1)):
                    avg_rating = float(match.group(1))
            
            reviews_count = 0
            reviews_element = soup.find('a', href=lambda x: x and '/otzyv/' in x and x.endswith('.htm'))
            if reviews_element:
                reviews_text = reviews_element.get_text(strip=True)
                match = re.search(r'(\d+)', reviews_text)
                if match:
                    try:
                        reviews_count = int(match.group(1))
                    except Exception as e:
                        logger.warning(f"Ошибка при преобразовании количества отзывов: {e}")
            
            if not reviews_count:
                for element in soup.find_all(text=re.compile(r'Всего\s*(\d+)\s*отзыв')):
                    match = re.search(r'Всего\s*(\d+)\s*отзыв', element)
                    if match:
                        try:
                            reviews_count = int(match.group(1))
                            break
                        except Exception as e:
                            logger.warning(f"Ошибка при преобразовании количества отзывов из текста: {e}")
            
            hotel_info = {
                'name': hotel_name,
                'description': description,
                'address': address_data["streetAddress"],
                'category': category,
                'image_url': image_url,
                'country': address_data["addressCountry"],
                'city': address_data["addressLocality"],
                'source_url': hotel_url,
                'source': 'saletur',
                'avg_rating': avg_rating,
                'reviews_count': reviews_count,
                'stars': stars
            }
            
            logger.info(f"Успешно извлечена информация об отеле: {hotel_name}, город: {address_data['addressLocality']}, адрес: {address_data['streetAddress']}, звездность: {stars}")
            logger.debug(f"Описание отеля (первые 200 символов): {description[:200]}...")
            
            if not hotel_info['name'] or len(hotel_info['name']) < 3:
                logger.warning(f"Название отеля слишком короткое или отсутствует: {hotel_info['name']}")
                path_parts = urlparse(hotel_url).path.split('/')
                for part in path_parts[::-1]:
                    if part and len(part) > 3 and '%D0%' not in part:
                        try:
                            from urllib.parse import unquote
                            hotel_info['name'] = unquote(part).replace('_', ' ').replace('.htm', '').title()
                            logger.info(f"Название отеля восстановлено из URL: {hotel_info['name']}")
                            break
                        except:
                            continue
            
            return hotel_info
    except Exception as e:
        logger.error(f"Ошибка при парсинге информации об отеле {hotel_url}: {e}")
        logger.exception("Детали ошибки:")
        return None

async def should_stop_parsing(session, current_url, last_review_date):
    try:
        logger.info(f"Проверка необходимости остановки парсинга для URL: {current_url}")
        logger.info(f"Дата последнего отзыва в базе: {last_review_date}")
        
        async with session.get(current_url, headers=HEADERS, timeout=REQUEST_TIMEOUT) as response:
            response.raise_for_status()
            text = await response.text()
            soup = BeautifulSoup(text, 'html.parser')
            
            reviews_container = soup.find('div', class_='tourBlock') or soup
            review_blocks = reviews_container.find_all('div', class_='man-icon', limit=5)
            
            if not review_blocks:
                logger.warning("Не найдены блоки с отзывами на странице")
                return False
            
            stop_count = 0
            for block in review_blocks:
                date_block = block.find_next('div', class_='date-icon')
                if date_block:
                    date_text = date_block.get_text(strip=True)
                    parsed_date = parse_review_date(date_text)
                    
                    if parsed_date:
                        logger.debug(f"Найдена дата отзыва на странице: {date_text} -> {parsed_date}")
                        
                        with get_db_connection() as conn:
                            cursor = conn.cursor()
                            cursor.execute('''
                            SELECT COUNT(*) FROM reviews
                            WHERE date = ?
                            ''', (parsed_date,))
                            exists_count = cursor.fetchone()[0]
                            
                            if exists_count > 0:
                                logger.info(f"Найден существующий отзыв с датой {parsed_date}, счетчик остановки: {stop_count + 1}")
                                stop_count += 1
                            else:
                                logger.debug(f"Отзыв с датой {parsed_date} отсутствует в базе")
                    else:
                        logger.warning(f"Не удалось распарсить дату: {date_text}")
            
            if stop_count >= min(3, len(review_blocks)):
                logger.info(f"Обнаружено {stop_count} существующих отзывов из {len(review_blocks)} проверенных. Останавливаем парсинг.")
                return True
            
            return False
    except Exception as e:
        logger.error(f"Ошибка при проверке необходимости остановки парсинга: {e}")
        return False

async def run_background_parser(batch_size=100, full_update=False):
    global BACKGROUND_PARSER_RUNNING, LAST_BATCH_PROCESSED, FETCHED_FULL_TEXT_URLS
    global MERGED_MAP, RATING_CANDIDATES_MAP, SKIPPED_HEADER_COUNT, ANOMALIES_EXAMPLES
    global PROBLEM_COUNTERS, TOTAL_CANDIDATES, PAGE_NO, VISITED_URLS
    
    if BACKGROUND_PARSER_RUNNING and not full_update:
        logger.info("Фоновый парсер уже запущен, пропускаем запуск")
        return 0
    
    BACKGROUND_PARSER_RUNNING = True
    start_time = time.time()
    total_processed = 0
    batch_count = 0
    
    try:
        MERGED_MAP = {}
        RATING_CANDIDATES_MAP = defaultdict(list)
        FETCHED_FULL_TEXT_URLS = set()
        VISITED_URLS = set()
        SKIPPED_HEADER_COUNT = 0
        ANOMALIES_EXAMPLES = []
        PROBLEM_COUNTERS = Counter()
        TOTAL_CANDIDATES = 0
        PAGE_NO = 0
        
        last_review_date = get_last_review_date()
        logger.info(f"Последний отзыв в базе от: {last_review_date}")
        
        if full_update:
            last_review_date = None
            logger.info("Запущено полное обновление. Будут обработаны все отзывы")
        
        max_pages = None
        max_reviews = None
        if not full_update:
            max_pages = MAX_PAGES_BACKGROUND
            max_reviews = MAX_REVIEWS_BACKGROUND
            logger.info(f"Запущено фоновое обновление. Максимум страниц: {max_pages}, отзывов: {max_reviews}")
        else:
            logger.info("Запущено полное обновление без ограничений")
        
        start_url = urljoin(BASE_URL, REVIEWS_PATH)
        current_url = start_url
        
        already_saved_keys = set()
        existing_reviews_count = 0
        
        async with aiohttp.ClientSession(headers=HEADERS) as session:
            while current_url:
                if max_pages is not None and PAGE_NO >= max_pages:
                    logger.info("[INFO] Достигнуто ограничение по страницам.")
                    break
                
                PAGE_NO += 1
                logger.info(f"[PAGE] Загружаю страницу #{PAGE_NO}: {current_url}")
                
                try:
                    async with session.get(current_url, timeout=REQUEST_TIMEOUT) as response:
                        response.raise_for_status()
                        text = await response.text()
                        soup = BeautifulSoup(text, 'html.parser')
                except Exception as e:
                    logger.error(f"[ERROR] Не удалось загрузить {current_url}: {e}")
                
                if not full_update and PAGE_NO > 1:
                    logger.info("Проверка необходимости остановки парсинга...")
                    if await should_stop_parsing(session, current_url, last_review_date):
                        logger.info("Прекращение парсинга, так как достигнуты уже существующие в базе отзывы")
                        break
                
                reviews_container = soup.find('div', class_='tourBlock') or soup
                def is_review_root(tag):
                    if tag.name != 'div':
                        return False
                    if tag.find('div', class_='man-icon') and tag.find('div', class_='date-icon'):
                        return True
                    return False
                
                roots = reviews_container.find_all(is_review_root)
                logger.info(f"[PAGE] Найдено candidate roots на странице: {len(roots)}")
                
                page_candidates = []
                for root in roots:
                    if max_reviews is not None and TOTAL_CANDIDATES >= max_reviews:
                        break
                    
                    try:
                        author = safe_text(root.find('div', class_='man-icon')) or "Аноним"
                        date_text = safe_text(root.find('div', class_='date-icon')) or ""
                        parsed_date = parse_review_date(date_text)
                        
                        siblings = root.find_next_siblings('div', limit=6)
                        rating = None
                        hotel_name = "Не указано"
                        hotel_url = ""
                        hotel_image = ""
                        hotel_stars = None
                        brief_text = ""
                        full_review_url = None
                        
                        subratings = {
                            'location': 0.0,
                            'room': 0.0,
                            'service': 0.0,
                            'cleanliness': 0.0
                        }
                        
                        for sib in siblings:
                            if rating is None:
                                rating = extract_rating_from_sibling_strict(sib)
                            
                            hotel_link = sib.find('a', href=lambda x: x and '/hotel/' in x)
                            if hotel_link and hotel_link.get('href'):
                                txt = hotel_link.get_text(" ", strip=True)
                                if txt and txt.lower() not in ('подробнее', 'читать далее', 'читать ещё', 'читать ещё ›', 'читать'):
                                    hotel_name = txt
                                    hotel_url = urljoin(BASE_URL, hotel_link['href'])
                                    
                                    star_el = sib.find(class_=lambda x: x and 'hl-star' in x) or sib.find_next(class_=lambda x: x and 'hl-star' in x)
                                    hotel_stars = parse_stars_from_element(star_el) or 0
                            
                            img = sib.find('img', src=lambda x: x and 'cdn1.saletur.ru' in x)
                            if img:
                                img_src = img.get('src', '')
                                if img_src and not img_src.startswith(('http://','https://')):
                                    img_src = urljoin(BASE_URL, img_src)
                                hotel_image = img_src
                                alt = img.get('alt') or img.get('title')
                                if alt and (hotel_name == "Не указано" or hotel_name.lower() in ('не указано', 'подробнее')):
                                    hotel_name = alt.strip()
                            
                            text_wrapper = None
                            if sib.get('style') and 'padding-bottom' in (sib.get('style') or ""):
                                text_wrapper = sib
                            else:
                                text_wrapper = sib.find('div', style=lambda x: x and 'padding-bottom:10px' in x)
                            
                            if text_wrapper:
                                candidate = text_wrapper.get_text(" ", strip=True)
                                if candidate:
                                    brief_text = candidate.split('Подробнее')[0].strip()
                                    more_link = text_wrapper.find('a', href=lambda x: x and '/otzyv/' in x and x.endswith('.htm'))
                                    if more_link and more_link.get('href'):
                                        full_review_url = urljoin(BASE_URL, more_link['href'])
                            
                            more_link_alt = sib.find('a', string=lambda s: isinstance(s, str) and 'Подробнее' in s)
                            if not full_review_url and more_link_alt and more_link_alt.get('href'):
                                full_review_url = urljoin(BASE_URL, more_link_alt['href'])
                        
                        has_content = bool((brief_text and brief_text.strip()) or full_review_url or hotel_url or hotel_image)
                        if not has_content:
                            SKIPPED_HEADER_COUNT += 1
                            continue
                        
                        if rating is not None and not is_valid_rating_number(rating):
                            PROBLEM_COUNTERS['invalid_rating_found'] += 1
                            ANOMALIES_EXAMPLES.append({'author': author, 'date': date_text, 'bad_rating': rating})
                            rating = None
                        
                        rating_val = float(rating) if (rating is not None) else 0.0
                        rdata = {
                            'author': author,
                            'date': parsed_date or date_text,
                            'rating': rating_val,
                            'hotel_name': hotel_name,
                            'hotel_url': hotel_url,
                            'hotel_image': hotel_image,
                            'hotel_stars': hotel_stars,
                            'brief_text': brief_text,
                            'full_review_url': full_review_url,
                            'full_text': '',
                            'location': subratings['location'],
                            'room': subratings['room'],
                            'service': subratings['service'],
                            'cleanliness': subratings['cleanliness']
                        }
                        
                        page_candidates.append(rdata)
                        TOTAL_CANDIDATES += 1
                    except Exception as e:
                        logger.warning(f"[WARN] Ошибка при парсинге корня на странице {current_url}: {e}")
                        continue
                
                logger.info(f"[PAGE] Отфильтровано кандидатов с контентом: {len(page_candidates)} (пропущено шапок на странице: {SKIPPED_HEADER_COUNT})")
                
                fetch_list = [(i, c['full_review_url']) for i, c in enumerate(page_candidates) if c.get('full_review_url') and c['full_review_url'] not in FETCHED_FULL_TEXT_URLS]
                if fetch_list:
                    for idx, url in fetch_list:
                        ft, subr = await get_full_review_text_async(session, url, HEADERS)
                        subratings_map = {
                            'Расположение': 'location',
                            'Номер': 'room',
                            'Обслуживание': 'service',
                            'Чистота': 'cleanliness'
                        }
                        if ft:
                            page_candidates[idx]['full_text'] = ft
                            rating_from_full = extract_rating_from_fulltext(ft)
                            if rating_from_full is not None and is_valid_rating_number(rating_from_full):
                                page_candidates[idx]['rating'] = float(rating_from_full)
                            for lab, field in subratings_map.items():
                                if lab in subr:
                                    page_candidates[idx][field] = subr[lab]
                        else:
                            page_candidates[idx]['full_text'] = page_candidates[idx]['brief_text'] or ''
                            if page_candidates[idx]['brief_text']:
                                subr_txt = extract_subratings_from_fulltext(page_candidates[idx]['brief_text'])
                                for lab, field in subratings_map.items():
                                    if lab in subr_txt:
                                        page_candidates[idx][field] = subr_txt[lab]
                        
                        FETCHED_FULL_TEXT_URLS.add(url)
                        await asyncio.sleep(random.uniform(0.15, 0.45))
                else:
                    for c in page_candidates:
                        if not c.get('full_text'):
                            c['full_text'] = c.get('brief_text') or ''
                        if c.get('full_text'):
                            subr_txt = extract_subratings_from_fulltext(c.get('full_text'))
                            subratings_map = {
                                'Расположение': 'location',
                                'Номер': 'room',
                                'Обслуживание': 'service',
                                'Чистота': 'cleanliness'
                            }
                            for lab, field in subratings_map.items():
                                if lab in subr_txt:
                                    c[field] = subr_txt[lab]
                
                for c in page_candidates:
                    key = make_key_for_record(c)
                    if key not in MERGED_MAP:
                        MERGED_MAP[key] = c.copy()
                        if c.get('full_text'):
                            rf = extract_rating_from_fulltext(c.get('full_text'))
                            if rf is not None and is_valid_rating_number(rf):
                                RATING_CANDIDATES_MAP[key].append(float(rf))
                        rfield = c.get('rating')
                        if rfield is not None and rfield != 0 and is_valid_rating_number(rfield):
                            RATING_CANDIDATES_MAP[key].append(float(rfield))
                    else:
                        existing = MERGED_MAP[key]
                        canon, new_ratings = choose_canonical(existing, c)
                        RATING_CANDIDATES_MAP[key].extend(new_ratings)
                        if RATING_CANDIDATES_MAP[key]:
                            canon['rating'] = float(median_from_list(RATING_CANDIDATES_MAP[key]))
                        else:
                            canon['rating'] = float(canon.get('rating') or 0.0)
                        if (not canon.get('hotel_name') or canon.get('hotel_name').lower() in ('не указано', 'подробнее')) and canon.get('full_text'):
                            hn = extract_hotel_name_from_fulltext(canon.get('full_text'))
                            if hn:
                                canon['hotel_name'] = hn
                        MERGED_MAP[key] = canon
                
                logger.info(f"[PAGE] Накоплено уникальных записей (после merge): {len(MERGED_MAP)}")                
                processed_reviews = 0
                hotels_cache = {}
                current_page_existing_count = 0                
                reviews_to_save = []
                hotels_to_update = set()
                
                for key, review in MERGED_MAP.items():
                    if key in already_saved_keys:
                        continue
                    
                    hotel_url = review.get('hotel_url', '')
                    if not hotel_url:
                        logger.warning(f"Отзыв без URL отеля: {review['author']}, {review['date']}")
                        continue
                    
                    if hotel_url not in hotels_cache:
                        hotel = get_hotel_by_url(hotel_url)
                        if not hotel:
                            hotel_info = await parse_hotel_info_async(session, hotel_url, HEADERS)
                            if hotel_info:
                                if hotel_info.get('stars', 0) == 0 and review.get('hotel_stars'):
                                    hotel_info['stars'] = review.get('hotel_stars', 0)
                                hotel_id = save_hotel_from_parser(hotel_info)
                                hotels_cache[hotel_url] = hotel_id
                                logger.info(f"Сохранен новый отель: {hotel_info['name']} (ID: {hotel_id})")
                                if hotel_id:
                                    update_hotel_rating(hotel_id)
                            else:
                                hotels_cache[hotel_url] = None
                                logger.error(f"Не удалось получить информацию об отеле: {hotel_url}")
                        else:
                            hotels_cache[hotel_url] = hotel['id']
                    
                    hotel_id = hotels_cache.get(hotel_url)
                    if hotel_id:
                        with get_db_connection() as conn:
                            cursor = conn.cursor()
                            cursor.execute('''
                            SELECT COUNT(*) FROM reviews
                            WHERE hotel_id = ? AND author = ? AND date = ? AND text LIKE ?
                            ''', (
                                hotel_id,
                                review.get('author', ''),
                                review.get('date', ''),
                                f"{review.get('full_text', review.get('brief_text', ''))[:50]}%"
                            ))
                            exists = cursor.fetchone()[0] > 0
                        
                        if exists:
                            logger.debug(f"Отзыв уже существует в базе для отеля ID {hotel_id}")
                            already_saved_keys.add(key)
                            existing_reviews_count += 1
                            current_page_existing_count += 1                            
                            stop_threshold = STOP_ON_EXISTING_REVIEWS_COUNT if full_update else STOP_ON_EXISTING_REVIEWS_COUNT                            
                            if existing_reviews_count >= stop_threshold:
                                logger.info(f"Обнаружено {existing_reviews_count} существующих отзывов подряд. Останавливаем парсер. (Режим: {'полное' if full_update else 'инкрементальное'} обновление)")
                                current_url = None
                                break
                            continue
                        
                        existing_reviews_count = 0
                        current_page_existing_count = 0
                        
                        review_data = {
                            'author': review['author'],
                            'date': review['date'],
                            'rating': review['rating'],
                            'hotel_id': hotel_id,
                            'full_text': review.get('full_text', review.get('brief_text', '')),
                            'brief_text': review.get('brief_text', ''),
                            'source_url': review.get('full_review_url', ''),
                            'source': 'saletur',
                            'location': review.get('location', 0.0),
                            'room': review.get('room', 0.0),
                            'service': review.get('service', 0.0),
                            'cleanliness': review.get('cleanliness', 0.0)
                        }
                        
                        reviews_to_save.append(review_data)
                        hotels_to_update.add(hotel_id)
                        already_saved_keys.add(key)
                
                for review_data in reviews_to_save:
                    try:
                        review_id = save_review_from_parser(review_data)
                        if review_id:
                            processed_reviews += 1
                            logger.info(f"Сохранен отзыв ID {review_id} для отеля ID {review_data['hotel_id']}, " +
                                      f"подоценки: Расположение={review_data['location']}, " +
                                      f"Номер={review_data['room']}, Обслуживание={review_data['service']}, " +
                                      f"Чистота={review_data['cleanliness']}")
                            if review_data['hotel_id']:
                                update_hotel_rating(review_data['hotel_id'])
                    except Exception as e:
                        logger.error(f"Ошибка при сохранении отзыва для отеля {review_data['hotel_id']}: {e}")
                
                for hotel_id in hotels_to_update:
                    try:
                        update_hotel_rating(hotel_id)
                    except Exception as e:
                        logger.error(f"Ошибка при обновлении рейтинга для отеля {hotel_id}: {e}")
                
                total_processed += processed_reviews
                logger.info(f"[PAGE] Обработано новых отзывов на странице: {processed_reviews}, всего в этой сессии: {total_processed}")
                
                if SAVE_EVERY_PAGES and (PAGE_NO % SAVE_EVERY_PAGES == 0):
                    logger.info(f"[SAVE] Промежуточное сохранение после {PAGE_NO} страниц. Обработано отзывов: {processed_reviews}")
                    batch_count += 1
                
                if max_reviews is not None and total_processed >= max_reviews:
                    logger.info(f"[INFO] Достигнуто ограничение по итоговым отзывам: {max_reviews}")
                    break
                
                next_url = find_next_page(soup, current_url)
                if next_url and urlparse(next_url).netloc == urlparse(BASE_URL).netloc:
                    if next_url in VISITED_URLS:
                        logger.info("[NAV] Next page уже посещён — останавливаемся (защита от циклов).")
                        break
                    VISITED_URLS.add(current_url)
                    if next_url == current_url:
                        logger.info("[NAV] Next page == current page — останавливаемся.")
                        break
                    current_url = next_url
                    await asyncio.sleep(0)
                    await asyncio.sleep(random.uniform(0.6, 1.8))
                else:
                    logger.info("[NAV] Ссылка на следующую страницу не найдена — завершение обхода.")
                    break
            
            duration = time.time() - start_time
            logger.info(f"Парсер завершил работу. Обработано отзывов: {total_processed}, "
                      f"время выполнения: {duration:.2f} секунд, обработано пакетов: {batch_count}")
            return total_processed
    
    except Exception as e:
        logger.error(f"Критическая ошибка при работе парсера: {e}")
        logger.exception("Детали ошибки:")
        return 0
    finally:
        BACKGROUND_PARSER_RUNNING = False
        LAST_BATCH_PROCESSED = total_processed