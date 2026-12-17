import os
import tldextract
import requests

# proxies = {
#     "http": "http://127.0.0.1:3129",
#     "https": "http://127.0.0.1:3129",
# }

# # Override session in tldextract
# tldextract.cache.requests = requests.Session()
# tldextract.cache.requests.proxies.update(proxies)
# Danh sách proxy


# # Session xoay proxy theo lượt
# class RoundRobinProxySession(requests.Session):
#     def __init__(self, proxies):
#         super().__init__()
#         self.proxies_list = proxies
#         self.index = 0

#     def request(self, method, url, *args, **kwargs):
#         proxy = self.proxies_list[self.index % len(self.proxies_list)]
#         self.index += 1  # tăng sau mỗi lần gọi
#         kwargs["proxies"] = {"http": proxy, "https": proxy}
#         print(f"[tldextract] Using proxy: {proxy}")  # Log proxy đang dùng (có thể tắt)
#         return super().request(method, url, *args, **kwargs)

# # Gán session vào tldextract
# tldextract.cache.requests = RoundRobinProxySession(PROXY_LIST)

BOT_NAME = "maps_reviews"
ROOT_FOLDER = "scrapy_googlemaps"

SPIDER_MODULES = ["scrapy_googlemaps.spiders"]
NEWSPIDER_MODULE = "scrapy_googlemaps.spiders"

USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36"
# FEEDS = {
#     "all_output.jsonl": {
#         "format": "jsonlines",
#         "overwrite": True
#     }
# }
ROBOTSTXT_OBEY = False
CONCURRENT_REQUESTS = 16
DOWNLOAD_TIMEOUT = 200
RETRY_ENABLED = True
RETRY_TIMES = 3
DOWNLOAD_DELAY = 0.3
CONCURRENT_REQUESTS_PER_DOMAIN = 3
CONCURRENT_REQUESTS_PER_IP = 3

COOKIES_ENABLED = True
COOKIES_DEBUG = True
TELNETCONSOLE_ENABLED = False

DOWNLOADER_MIDDLEWARES = {
    "scrapy.downloadermiddlewares.httpcompression.HttpCompressionMiddleware": 210,
    # 'scrapy_googlemaps.middlewares.RandomProxyMiddleware': 100,
    "scrapy.downloadermiddlewares.httpproxy.HttpProxyMiddleware": 110,
    "scrapy_googlemaps.middlewares.MapsDownloaderMiddleware": 300,
    "scrapy_googlemaps.middlewares.MapsErrorMiddleware": 400,
    "scrapy_googlemaps.middlewares.MapsRequestLogMiddleware": 500,
    # "scrapy.downloadermiddlewares.tldextract.TLDExtractMiddleware": None,
    # Có thể thêm middleware custom tại đây nếu cần
}

REDIRECT_ENABLED = True

ITEM_PIPELINES = {
    "scrapy_googlemaps.pipelines.GoogleMapsPipeline": 300,
    "scrapy_googlemaps.pipelines.GoogleMapsPipeline": 400,
}
SPIDER_MIDDLEWARES = {
    "scrapy_googlemaps.middlewares.MapsSpiderMiddleware": 543,
}
REQUEST_FINGERPRINTER_IMPLEMENTATION = "2.7"
TWISTED_REACTOR = "twisted.internet.asyncioreactor.AsyncioSelectorReactor"
FEED_EXPORT_ENCODING = "utf-8"

LOG_ENABLED = True
LOG_LEVEL = "INFO"
LOG_FORMAT = f"%(asctime)s [{BOT_NAME}] %(levelname)s: %(message)s"
LOG_FILE = None

# ================= Kafka =================
KAFKA_BOOTSTRAP_SERVERS = ["127.0.0.1:30390"]
KAFKA_SECURITY_PROTOCOL = "SSL"
KAFKA_SSL_CAFILE = os.path.join(ROOT_FOLDER, "ssl", "ca.pem")
KAFKA_SSL_KEYFILE = os.path.join(ROOT_FOLDER, "ssl", "key.pem")
KAFKA_SSL_CERTFILE = os.path.join(ROOT_FOLDER, "ssl", "certificate.pem")
KAFKA_SSL_CHECK_HOSTNAME = False
KAFKA_GROUP_ID = "group-maps-reviews"

# Topic sử dụng cho maps_reviews
KAFKA_TOPIC_INPUT = "crawler-profile-scheduler-review-googlemap-15min"
KAFKA_AUTO_OFFSET_RESET = "earliest"
KAFKA_TOPIC_OUTPUT_PROFILE = "crawler-profile-googlemap"
KAFKA_TOPIC_OUTPUT_REVIEW = "crawler-review-map"
KAFKA_TOPIC_INFO_USER = "crawler-googlemap-user-info"
KAFKA_TOPIC_OUTPUT_IMAGE_REVIEW = "crawler-image-review"
KAFKA_TOPIC_IMAGES = "crawler-images-incoming-high-priorities"
DOWNLOAD_FAIL_ON_DATALOSS = False
# ================= Redis =================
REDIS_CACHE_LINK = "maps_reviews:crawl"
REDIS_HOST = "127.0.0.1"
REDIS_PORT = 30996
REDIS_DB = 0

# ================= Elasticsearch =================
# ES_HOST = "http://127.0.0.1:30584"
ES_HOST = "http://127.0.0.1:31407"
ES_INDEX_CRAWLED_TIME = "crawler-profiles"
ES_INDEX = "profiles"
ES_QUERY = {"sort": {"inserted_time": "DESC"}}

# ================= API =================
API_GATE_WAY = "https://crawler-dev-profiles.example.local/"
API_GATE_WAY_TEMPLATES = "https://crawler-dev-profiles.example.local/templates"
API_KEY_TEMPLATES = "your_secret_here"
API_KEY_APP = "your_secret_here"
END_POINT_API = "https://crawler-dev-profiles.example.local"

# ================= IDM =================
IDM_DOMAIN = "https://idm-upload.servicesmic.org"
IDM_API_KEY = "your_secret_here"

# ================= Proxy =================
PROXY = "http://127.0.0.1:3128"
PROXY_4G = "http://127.0.0.1:3129"
PROXY_LIST = [
    "http://127.0.0.1:3129",
    "http://127.0.0.1:3128",
]
