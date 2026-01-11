import time
import logging
from collections import OrderedDict

logger = logging.getLogger(__name__)

class CacheManager:
    def __init__(self, max_size=1000, default_ttl=300):
        self.cache = OrderedDict()
        self.max_size = max_size
        self.default_ttl = default_ttl
        self.hits = 0
        self.misses = 0

    def _evict_old_items(self):
        current_time = time.time()
        keys_to_delete = []
        
        for key, item in self.cache.items():
            if current_time > item['expires_at']:
                keys_to_delete.append(key)
        
        for key in keys_to_delete:
            del self.cache[key]
            logger.debug(f"Удален устаревший элемент из кэша: {key}")

    def _evict_lru_items(self):
        while len(self.cache) > self.max_size:
            self.cache.popitem(last=False)
            logger.debug("Удален наименее используемый элемент из кэша из-за превышения размера")

    def get(self, key):
        self._evict_old_items()
        
        if key in self.cache:
            item = self.cache[key]
            if time.time() < item['expires_at']:
                self.cache.move_to_end(key)
                self.hits += 1
                return item['value']
            else:
                del self.cache[key]
        
        self.misses += 1
        return None

    def set(self, key, value, ttl=None):
        self._evict_old_items()
        self._evict_lru_items()
        
        expires_at = time.time() + (ttl if ttl is not None else self.default_ttl)
        self.cache[key] = {
            'value': value,
            'expires_at': expires_at,
            'created_at': time.time()
        }
        self.cache.move_to_end(key)
        return True

    def delete(self, key):
        if key in self.cache:
            del self.cache[key]
            logger.debug(f"Элемент удалён из кэша по ключу: {key}")
            return True
        return False

    def invalidate_by_prefix(self, prefix):
        keys_to_delete = [key for key in self.cache if key.startswith(prefix)]
        count = 0
        for key in keys_to_delete:
            del self.cache[key]
            count += 1
        logger.info(f"Инвалидировано элементов кэша с префиксом '{prefix}': {count}")
        return count

    def invalidate_all(self):
        count = len(self.cache)
        self.cache.clear()
        logger.info(f"Весь кэш очищен. Удалено элементов: {count}")
        return count
    
    def invalidate_hotel_reviews(self, hotel_id):
        prefix = f"review_summary_{hotel_id}"
        return self.invalidate_by_prefix(prefix)

    def get_stats(self):
        return {
            'size': len(self.cache),
            'max_size': self.max_size,
            'hits': self.hits,
            'misses': self.misses,
            'hit_ratio': self.hits / (self.hits + self.misses) if (self.hits + self.misses) > 0 else 0
        }