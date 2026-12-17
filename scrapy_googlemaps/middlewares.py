from scrapy import signals
from scrapy.exceptions import IgnoreRequest
from scrapy.utils.project import get_project_settings
from kafka import KafkaProducer
import logging
import random
import json
import time
from urllib.parse import urlparse


class MapsSpiderMiddleware:
    @classmethod
    def from_crawler(cls, crawler):
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_spider_input(self, response, spider):
        return None

    def process_spider_output(self, response, result, spider):
        for i in result:
            yield i

    def process_spider_exception(self, response, exception, spider):
        pass

    def process_start_requests(self, start_requests, spider):
        for r in start_requests:
            yield r

    def spider_opened(self, spider):
        logger = getattr(spider, "logger", logging.getLogger(__name__))
        logger.info(f"Spider opened: {spider.name}")


class MapsDownloaderMiddleware:
    @classmethod
    def from_crawler(cls, crawler):
        s = cls()
        s.proxies = crawler.settings.get("PROXY_LIST", [])
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_request(self, request, spider):
        if self.proxies:
            proxy = random.choice(self.proxies)
            request.meta["proxy"] = proxy
            logger = getattr(spider, "logger", logging.getLogger(__name__))
            logger.debug(f"[PROXY] Using proxy: {proxy}")
        return None

    def process_response(self, request, response, spider):
        logger = getattr(spider, "logger", logging.getLogger(__name__))
        if response.status in [403, 429, 503]:
            logger.warning(f"[BLOCKED] Retrying {request.url} due to status {response.status}")
            new_request = request.copy()
            new_request.dont_filter = True
            if self.proxies:
                new_proxy = random.choice(self.proxies)
                new_request.meta["proxy"] = new_proxy
                logger.debug(f"[PROXY-RETRY] Switching to proxy: {new_proxy}")
            return new_request
        elif response.status >= 400:
            raise IgnoreRequest(f"[HTTP {response.status}] Dropping: {request.url}")
        return response

    def process_exception(self, request, exception, spider):
        logger = getattr(spider, "logger", logging.getLogger(__name__))
        if self.proxies:
            new_proxy = random.choice(self.proxies)
            retry_request = request.copy()
            retry_request.meta["proxy"] = new_proxy
            retry_request.dont_filter = True
            logger.warning(f"[RETRY-EXCEPTION] {request.url} via new proxy: {new_proxy} (reason: {exception})")
            return retry_request
        return None

    def spider_opened(self, spider):
        logger = getattr(spider, "logger", logging.getLogger(__name__))
        logger.info(f"Spider opened with downloader middleware: {spider.name}")


class MapsErrorMiddleware:
    @classmethod
    def from_crawler(cls, crawler):
        return cls()

    def __init__(self):
        self.logger = logging.getLogger("MapsErrorMiddleware")

    def process_response(self, request, response, spider):
        if response.status >= 400:
            self.logger.error(f"[HTTP {response.status}] URL: {request.url}")
        return response

    def process_exception(self, request, exception, spider):
        if not isinstance(exception, IgnoreRequest):
            self.logger.error(f"[EXCEPTION] {request.url} - {exception}")


class MapsRequestLogMiddleware:
    def __init__(self):
        settings = get_project_settings()
        self.topic = "crawler-requests"
        self.channel_name = "maps_reviews"
        self.producer = KafkaProducer(
            bootstrap_servers=settings["KAFKA_BOOTSTRAP_SERVERS"],
            security_protocol=settings["KAFKA_SECURITY_PROTOCOL"],
            ssl_cafile=settings["KAFKA_SSL_CAFILE"],
            ssl_keyfile=settings["KAFKA_SSL_KEYFILE"],
            ssl_certfile=settings["KAFKA_SSL_CERTFILE"],
            ssl_check_hostname=settings["KAFKA_SSL_CHECK_HOSTNAME"],
            api_version=(1, 0, 0),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    @classmethod
    def from_crawler(cls, crawler):
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        crawler.signals.connect(s.close_spider, signal=signals.spider_closed)
        return s

    def process_response(self, request, response, spider):
        domain = urlparse(response.url).netloc
        log_data = {
            "url": response.url,
            "domain": domain,
            "status_code": response.status,
            "spider_name": spider.name,
            "created_time": int(time.time() * 1000),
            "channel_name": self.channel_name,
        }
        self.producer.send(self.topic, log_data)
        return response

    def process_exception(self, request, exception, spider):
        domain = urlparse(request.url).netloc
        log_data = {
            "url": request.url,
            "domain": domain,
            "status_code": 503,
            "spider_name": spider.name,
            "created_time": int(time.time() * 1000),
            "channel_name": self.channel_name,
            "exception": str(exception),
        }
        self.producer.send(self.topic, log_data)

    def spider_opened(self, spider):
        logger = getattr(spider, "logger", logging.getLogger(__name__))
        logger.info("Spider opened: %s" % spider.name)

    def close_spider(self, spider):
        self.producer.flush()
        logger = getattr(spider, "logger", logging.getLogger(__name__))
        logger.info("Kafka producer flushed on spider close")
