from concurrent.futures import ThreadPoolExecutor

from cdisc_rules_engine.services.cache.in_memory_cache_service import (
    InMemoryCacheService,
)


def test_cache_value_exceeds_max_size():
    cache = InMemoryCacheService(max_size=1)
    cache.add("test", "this is a test")
    assert cache.get("test") is None


def test_get_all_by_prefix():
    cache = InMemoryCacheService()
    cache.add("test", "this is a test")
    assert cache.get_all_by_prefix("te") == ["this is a test"]


def test_clear():
    cache = InMemoryCacheService()
    cache.add("test", "this is a test")
    cache.clear("test")
    assert cache.get("test") is None


def test_filter_cache():
    cache = InMemoryCacheService()
    cache.add("test", "this is a test")
    assert cache.filter_cache("te") == {"test": "this is a test"}


def test_get_by_regex():
    cache = InMemoryCacheService()
    cache.add("test", "this is a test")
    cache.add("hi", "bye")
    assert cache.get_by_regex("*t") == {"test": "this is a test"}


def test_clear_all_with_prefix():
    cache = InMemoryCacheService()
    cache.add("test", "this is a test")
    cache.add("hi", "bye")
    cache.clear_all("te")
    assert cache.exists("hi")
    assert not cache.exists("test")


def test_concurrent_cache_reads_and_evictions():
    cache = InMemoryCacheService(max_size=256)

    def read_and_write(worker):
        for i in range(250):
            key = str((worker + i) % 12)
            cache.add(key, key)
            assert cache.get(key) in (None, key)
            assert all(k == v for k, v in cache.filter_cache("").items())

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(read_and_write, range(4)))


def test_dataset_keys_snapshot():
    cache = InMemoryCacheService()
    cache.add_dataset("AE", "events")
    keys = cache.dataset_keys()
    cache.add_dataset("DM", "subjects")
    assert list(keys) == ["AE"]
