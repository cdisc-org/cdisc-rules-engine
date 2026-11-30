import re
from typing import List
from pympler import asizeof
import sys
from cdisc_rules_engine.interfaces import (
    CacheServiceInterface,
)
from cdisc_rules_engine.models.dataset import DatasetInterface, PandasDataset
from cachetools import LRUCache
import psutil
from multiprocessing import Lock, RLock
from cdisc_rules_engine.services import logger


def cust_asizeof(obj):
    try:
        return asizeof.asizeof(obj)
    except (ValueError, TypeError, AttributeError):
        return sys.getsizeof(obj)


def get_data_size(dataset):
    if isinstance(dataset, DatasetInterface):
        return dataset.size
    else:
        return cust_asizeof(dataset)


class InMemoryCacheService(CacheServiceInterface):
    _instance = None

    @classmethod
    def get_instance(cls, **kwargs):
        if cls._instance is None:
            cls._instance = cls(**kwargs)
        return cls._instance

    def __init__(self, max_size=None, **kwargs):
        self.max_size = max_size or psutil.virtual_memory().available * 0.25
        self.cache_lock = RLock()
        self.cache = LRUCache(maxsize=self.max_size, getsizeof=cust_asizeof)
        self.max_dataset_cache_size = psutil.virtual_memory().available * 0.5
        self.dataset_cache_lock = Lock()
        self.dataset_cache = LRUCache(
            maxsize=self.max_dataset_cache_size, getsizeof=get_data_size
        )

    def add(self, cache_key, data):
        if get_data_size(data) > self.max_size:
            return
        try:
            with self.cache_lock:
                self.cache[cache_key] = data
        except ValueError as e:
            # Sometimes pympler.asizeof raises:
            #  ValueError: invalid option: reset(base=-n)
            # Log the cache error but continue with the operation
            # Cache failures should not prevent rule validation
            logger.warning(
                f"Failed to add result to cache for key '{cache_key}': {e}. "
                f"Continuing with operation result."
            )

    def add_dataset(self, cache_key, data):
        if get_data_size(data) > self.max_dataset_cache_size:
            return
        with self.dataset_cache_lock:
            self.dataset_cache[cache_key] = data

    def get_dataset(self, cache_key):
        with self.dataset_cache_lock:
            cached = self.dataset_cache.get(cache_key)
        if type(cached) is PandasDataset:
            return PandasDataset(cached.data.copy(deep=False))
        return cached

    def add_batch(
        self,
        items: List[dict],
        cache_key_name: str,
        pop_cache_key: bool = False,
        prefix: str = "",
    ):
        for item in items:
            cache_key: str = item[cache_key_name]
            if pop_cache_key:
                item.pop(cache_key_name)
            self.add(prefix + cache_key, item)

    def get(self, cache_key):
        # An LRU lookup also updates the eviction order.
        with self.cache_lock:
            cached = self.cache.get(cache_key)
        if type(cached) is PandasDataset:
            return PandasDataset(cached.data.copy(deep=False))
        return cached

    def get_all(self, cache_keys: List[str]):
        return [self.get(key) for key in cache_keys]

    def get_all_by_prefix(self, prefix):
        return list(self.filter_cache(prefix).values())

    def dataset_keys(self):
        with self.dataset_cache_lock:
            return list(self.dataset_cache)

    def filter_cache(self, prefix: str) -> dict:
        with self.cache_lock:
            return {k: self.get(k) for k in self.cache if k.startswith(prefix)}

    def get_by_regex(self, regex: str) -> dict:
        regex = regex.replace("*", ".*")
        with self.cache_lock:
            return {k: self.get(k) for k in self.cache if re.search(regex, k)}

    def exists(self, cache_key):
        with self.cache_lock:
            return cache_key in self.cache

    def clear(self, cache_key):
        with self.cache_lock:
            self.cache.pop(cache_key, "invalid")

    def clear_all(self, prefix: str = None):
        with self.cache_lock:
            if prefix:
                keys_to_remove = [key for key in self.cache if key.startswith(prefix)]
                for key in keys_to_remove:
                    self.clear(key)
            else:
                self.cache.clear()

    def add_all(self, data: dict):
        for key, val in data.items():
            self.add(key, val)
