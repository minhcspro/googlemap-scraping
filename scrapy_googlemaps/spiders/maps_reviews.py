import scrapy
import re
import json
from urllib.parse import quote
import time
import os
import hashlib
from kafka import KafkaProducer
from scrapy.exceptions import CloseSpider
from scrapy.utils.project import get_project_settings
import kafka
import redis
import random
import requests, logging
import urllib3
from scrapy_googlemaps.kafka_logging import KafkaLoggingHandler
from scrapy.http import Request
from scrapy.utils.defer import deferred_from_coro
from elasticsearch import Elasticsearch
import urllib.parse
from pydispatch import dispatcher
from urllib.parse import urljoin
from scrapy import signals
from datetime import datetime, timezone, timedelta
from http.cookies import SimpleCookie

def safe_extract(obj, *path, default=""):
    try:
        for p in path:
            obj = obj[p]
        return obj
    except Exception:
        return default


class GoogleMapsSpider(scrapy.Spider):
    name = "maps_reviews"

    def __init__(
        self,
        proxy=None,
        topic=None,
        ttl=None,
        domain=None,
        check_lag=None,
    ):
        # super().__init__(*args, **kwargs)
        logging.getLogger().addHandler(KafkaLoggingHandler())
        dispatcher.connect(self.spider_closed, signals.spider_closed)

        self.settings = get_project_settings()
        self.users_to_parse = set()
        self.logged_in = False
        self.my_proxy = proxy if proxy else ""
        self.proxy_server = self.settings["PROXY"]
        self.proxy_4g = self.settings["PROXY_4G"]
        # self.proxy = proxy if proxy else random.choice(self.settings["PROXY_LIST"])
        self.images_ignore_items = self.settings["IMAGES_IGNORE_ITEMS"]
        self.ttl = ttl
        self.domain = domain
        self.apiGateWay = self.settings["API_GATE_WAY_TEMPLATES"]
        self.redis_conn = redis.StrictRedis(
            host=self.settings["REDIS_HOST"],
            port=self.settings["REDIS_PORT"],
            db=self.settings["REDIS_DB"],
        )
        self.redis_cache = self.settings["REDIS_CACHE_LINK"]
        self.topic = self.settings["KAFKA_TOPIC_INPUT"]
        self.topic_retry = self.settings["KAFKA_TOPIC_IMAGES_RETRY"]
        if topic:
            self.topic = topic
        self.es = Elasticsearch(
            self.settings["ES_HOST"],
            sniff_timeout=30,
            timeout=30,
            max_retries=3,
            retry_on_timeout=True,
        )
        self.check_lag = True if check_lag else False
        self.template_dict = {}
        self.dict_data_last_updated_time = {}
        self.headers = ""
        self.user_agent = self.settings["USER_AGENT"]
        self.profile_extra = self.settings["KAFKA_TOPIC_PROFILE_EXTRA"]
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:147.0) Gecko/20100101 Firefox/147.0',
            # 'cookie': 'NID=530=L-k-rQ30LdELmuXSpZ9om7QkA-I34o0qkQ9RINNWFx6lUjIsOzyDdwDLRMuUJdUZ45tXbH48eYW2ULOKfV6tLFzLKpBqGA1e965QUjWKNy6Cowj7Ca0xqu6nSn-lVOOTanz65yUATEzSbGDXYMYTRiL9Aiy9eercvy_rbD4nWIer4r2ZIKJbaTnVG82Zhk1ulxDoEDzyfqacH3nmrUQlu5-YkIJWFuvNBflpPRz2J4BZN6Kp2SlslNF5-NdwbD47QM8w21xd8-swvJLAI3gvjZ1kwvoPpavEUkZiiHhold1q6GVT1lPs_hsWXRj-zQtEK3QFOLYDmUHjttNnq8g-JN4UkvAus-ZJTEIYun5uGcBgAl_gKLKsx3177BVWktcPrnNXQf8wflkP0k9STMEdKiYSq3EnYWE9SPqBhMdyuwDTNrkUb7Bpq9_dHCY'
        }

    def spider_closed(self, spider):
        print("Crawl finished!")

    def start_requests(self):
        self.get_source()
        if self.check_lag:
            self.get_lag_kafka()
        self.logger.info(
            f"[CRAWLER-MONITOR] [{self.name}] [ITEM] [Topic:{self.topic}] Total source: {len(self.queue)}"
        )
        
        self.my_proxy = self.proxy_server
        print("Using proxy:", self.my_proxy)
        
        # self.queue = [
        #     {
        #     "url": "https://maps.app.goo.gl/x4NW2q92Qbhcw2sG9",
        #     "source_status_info": [
        #         {
        #         "id": "K1__NZEBalQ0MVHpkWDl",
        #         "name": "Alive",
        #         "value": "alive"
        #         },
        #         {
        #         "id": "J1__NZEBalQ0MVHpKWDw",
        #         "name": "Crawled",
        #         "value": "crawled"
        #         }
        #     ],
        #     "updated_time": 1749615139266,
        #     "id": "x4NW2q92Qbhcw2sG9",
        #     "categories": [
        #         "ba513527-5e41-4a1e-b713-21d381d7e841|bd1d2340551d510c1e6d1ca7db4bfa81"
        #     ],
        #     "crawled_time": 1773940245178,
        #     "name": "War Remnants Museum",
        #     "created_time": 1748855316894,
        #     "is_tracking": False,
        #     "profile_ids": [
        #         "x4NW2q92Qbhcw2sG9",
        #         "0x31752f30a23708cf:0x7cd94adf2b1474aa"
        #     ],
        #     "social_id": "x4NW2q92Qbhcw2sG9",
        #     "category_info": [
        #         {
        #         "id": "ba513527-5e41-4a1e-b713-21d381d7e841|bd1d2340551d510c1e6d1ca7db4bfa81",
        #         "name": "ba513527-5e41-4a1e-b713-21d381d7e841|bd1d2340551d510c1e6d1ca7db4bfa81",
        #         "slug": "ba513527-5e41-4a1e-b713-21d381d7e841|bd1d2340551d510c1e6d1ca7db4bfa81"
        #         }
        #     ],
        #     "profile_id": "x4NW2q92Qbhcw2sG9",
        #     "sensitive": 0,
        #     "type": "review",
        #     "ttl": 86400,
        #     "tenants": [
        #         {
        #         "id": "9c70933aff6b2a6d08c687a6cbb6b765",
        #         "name": "Crawler",
        #         "project": "app",
        #         "category_ids": []
        #         },
        #         {
        #         "id": "fa9c1465e66f185138e053dbd19932c0",
        #         "name": "HCM",
        #         "project": "ho_chi_minh",
        #         "category_ids": []
        #         },
        #         {
        #         "id": "bd1d2340551d510c1e6d1ca7db4bfa81",
        #         "name": "crawler cache",
        #         "project": "cache",
        #         "category_ids": [
        #             "ba513527-5e41-4a1e-b713-21d381d7e841"
        #         ]
        #         }
        #     ],
        #     "active": True,
        #     "attachments": [],
        #     "channel_name": "googlemap",
        #     "seed_url": "https://maps.app.goo.gl/x4NW2q92Qbhcw2sG9"
        #     }
        # ]
        for source in self.queue:
            input_data = json.loads(source)
            # input_data = source
            source_url = (
                input_data["seed_url"]
                if "seed_url" in input_data
                else input_data["url"]
            )
            if "https://" not in source_url and "http://" not in source_url:
                self.logger.info(
                    f"[CRAWLER-MONITOR] [{self.name}] [INFO] [{input_data['profile_id']}] No \"http://\" or \"https://' in url: {source_url}"
                )
                _item = {
                    "profile_id": input_data["profile_id"],
                    # "source_status": ["dead"]
                    "source_status": ["No http/https"],
                }
                self.update_status_source(_item)
                continue

            profile_id = input_data.get("profile_id", "")
            self.logger.info(
                f"[CRAWLER-MONITOR] [START] [{profile_id}] Beginning data collection PROFILE_ID {profile_id}"
            )

            yield scrapy.Request(
                url=input_data["url"],
                meta={"input_data": input_data, "proxy": self.my_proxy},
                callback=self.resolve_redirect,
                headers= self.headers,
                dont_filter=False,
            )

    def get_source(self):
        self.logger.info(f"[CRAWLER-MONITOR] [{self.name}] [START] GET SOURCE")
        self.queue = []
        # self.queue.append(json.dumps())
        try:
            consumers = kafka.KafkaConsumer(
                bootstrap_servers=self.settings["KAFKA_BOOTSTRAP_SERVERS"],
                security_protocol=self.settings["KAFKA_SECURITY_PROTOCOL"],
                ssl_cafile=self.settings["KAFKA_SSL_CAFILE"],
                ssl_keyfile=self.settings["KAFKA_SSL_KEYFILE"],
                ssl_certfile=self.settings["KAFKA_SSL_CERTFILE"],
                group_id=self.settings["KAFKA_GROUP_ID"],
                # group_id=str(time.time()),
                auto_offset_reset=self.settings["KAFKA_AUTO_OFFSET_RESET"],
                ssl_check_hostname=self.settings["KAFKA_SSL_CHECK_HOSTNAME"],
                api_version=(1, 0, 0),
            )
            #test bug
            # self.logger.info(f"Subscribing to topic: {self.topic} (type={type(self.topic)})")
            consumers.subscribe([self.topic])
            messages = consumers.poll(50000, 70)#70
            for tp, message in messages.items():
                for msg in message:
                    self.queue.append(msg.value)
            time.sleep(1)
            consumers.close()
        except Exception as e:
            # self.logger.error(f'Kafka: {e}')
            self.logger.error(
                f"[CRAWLER-MONITOR] [{self.name}] [ERROR] [{self.topic}] {e}"
            )

    def cache_link(self, key, update_time):
        try:
            set_name = f"{self.redis_cache}:ggmap_idm"
            value = {"update_time": update_time, "push_time": int(time.time())}
            self.redis_conn.hset(set_name, key, json.dumps(value))
            return True
        except Exception as e:
            self.logger.error(f"Redis cache_link error: {e}")
            return False

    def check_link(self, key, current_update_time):
        try:
            set_name = f"{self.redis_cache}:ggmap_idm"
            data = self.redis_conn.hget(set_name, key)
            if not data:
                return True
            data = json.loads(data)
            cached_update_time = data.get("update_time")
            push_time = data.get("push_time", 0)
            now = int(time.time())
            if str(current_update_time) != str(cached_update_time) and (
                now - int(push_time) < 7 * 24 * 3600
            ):
                return True
        except Exception as e:
            self.logger.error(f"Redis check_link error: {e}")
        return False

    def resolve_redirect(self, response):
        input_data = response.meta["input_data"]
        source_status = {
            "profile_id": input_data["profile_id"],
            "source_status": ["crawled", "alive"],
        }
        self.update_status_source(source_status)
        profile_id = input_data.get("profile_id", "")
        self.logger.info(
            f"[CRAWLER-MONITOR] [RESPONSE] [{profile_id}] Received response PROFILE_ID {profile_id}"
        )
        self.sent_time_crawl(input_data)
        resolved_url = response.headers.get("Location")
        
        if not resolved_url:
            resolved_url = response.url
        
        geo_id = self.extract_geo_id(resolved_url)
        place_name = self.extract_place_name(resolved_url)
        input_data["profile_id"] = next((p for p in input_data['profile_ids'] if ":" in p), "")  
        if not input_data["profile_id"]:
            input_data["profile_id"] = geo_id

        if not geo_id:
            self.logger.error(
                f"[CRAWLER-MONITOR] [ERROR] [{profile_id}] Failed to extract geo_id from URL: {resolved_url}"
            )
            raise CloseSpider(f"Cannot extract geo_id from URL: {resolved_url}")
        if not place_name:
            self.logger.error(
                f"[CRAWLER-MONITOR] [ERROR] [{profile_id}] Failed to extract place_name from URL: {resolved_url}"
            )
            raise CloseSpider(f"Cannot extract geo_id from URL: {resolved_url}")
        input_data["resolved_url"] = resolved_url
        input_data["geo_id"] = geo_id
        input_data["place_name"] = place_name
        
        yield scrapy.Request(
            url= f"https://www.google.com/maps/preview/place?authuser=0&hl=vi&pb=!1m16!1s{geo_id}!3m8!1m3!1d9859.777785255488!2d106.6920916!3d10.7795106!3m2!1i842!2i966!4f13.1!4m2!3d10.7759656!4d106.6996476!15m2!1m1!4s/m/02pxf_c!12m4!2m3!1i360!2i120!4i8!13m57!2m2!1i203!2i100!3m2!2i4!5b1!6m6!1m2!1i86!2i86!1m2!1i408!2i240!7m33!1m3!1e1!2b0!3e3!1m3!1e2!2b1!3e2!1m3!1e2!2b0!3e3!1m3!1e8!2b0!3e3!1m3!1e10!2b0!3e3!1m3!1e10!2b1!3e2!1m3!1e10!2b0!3e4!1m3!1e9!2b1!3e2!2b1!9b0!15m8!1m7!1m2!1m1!1e2!2m2!1i195!2i195!3i20!14m2!1snX86afKhCeO8wPAPmpW58Q4!7e81!15m108!1m31!13m9!2b1!3b1!4b1!6i1!8b1!9b1!14b1!20b1!25b1!18m20!3b1!4b1!5b1!6b1!9b1!13b1!14b1!17b1!20b1!21b1!22b1!27m1!1b0!28b0!30b1!32b1!33m1!1b1!34b1!36e2!10m1!8e3!11m1!3e1!14m1!3b0!17b1!20m2!1e3!1e6!24b1!25b1!26b1!27b1!29b1!30m1!2b1!36b1!37b1!39m3!2m2!2i1!3i1!43b1!52b1!55b1!56m1!1b1!61m2!1m1!1e1!65m5!3m4!1m3!1m2!1i224!2i298!72m22!1m8!2b1!5b1!7b1!12m4!1b1!2b1!4m1!1e1!4b1!8m10!1m6!4m1!1e1!4m1!1e3!4m1!1e4!3sother_user_google_review_posts__and__hotel_and_vr_partner_review_posts!6m1!1e1!9b1!89b1!98m3!1b1!2b1!3b1!103b1!113b1!114m3!1b1!2m1!1b1!117b1!122m1!1b1!126b1!127b1!21m28!1m6!1m2!1i0!2i0!2m2!1i530!2i966!1m6!1m2!1i792!2i0!2m2!1i842!2i966!1m6!1m2!1i0!2i0!2m2!1i842!2i20!1m6!1m2!1i0!2i946!2m2!1i842!2i966!22m1!1e81!30m6!3b1!6m1!2b1!7m1!2b1!9b1!34m5!7b1!10b1!14b1!15m1!1b0!37i761!39zQuG6o28gdMOgbmcgVGjDoG5oIHBo4buRIEjhu5MgQ2jDrSBNaW5o&q={place_name}",
            callback=self.parse_place_info,
            headers=self.headers,
            meta={"input_data": input_data, "proxy": self.my_proxy},
            dont_filter=False,
        )
        
        # request get image
        headers = {
            # 'accept': '*/*',
            # 'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
            # 'cache-control': 'no-cache',
            'content-type': 'application/x-www-form-urlencoded;charset=UTF-8',
            'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
            'cookie': 'NID=528=Edj-XQ6FeY4qxOVZuSFnz8tcu63rA36abzzSd87T4VE6WBir5CPUoNYyERZ0QjVLXdHQAr-cqopSVFrZYnbe8uydqx-orNUoJsLdhzeoGoJwFJQyURFhYzSN6VLzNRwe9nzG7pQiBwiKiLfkq_1TemhekJ3qXUmZWdSRu5zNu3_PMcXzmqJIy8oO96nnrQmw1kuqgjRdV9mdoMvtB6RjRG0gISqDvKyiQsROZIj6tnsYTOhlbo83QqIuVBNrfrFn_8weWTBwbxlVPt7tGt3VM_YQ9Tz03mL8d-ghku9TsT-E56KXpVIhO65YshcmdrMPkMp9A41QlM6MjgumEqaqED6KiABuL1UB3u0xYWkJxZMSYzDOc0Xh_fqqL2sl1I4mF2OWaYcQUO_GJsymglV3gQGlJXyrEt_XoxtyJQ6nFFY6DzDEZyikKrrpmP3LNEFQUns'
        }
        data = f'f.req=%5B%5B%5B%22hspqX%22%2C%22%5B2%2Cnull%2C%5B%5C%22{geo_id.replace(":", "%3A")}%5C%22%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C0%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C%5B%5Bnull%2Cnull%2Cnull%2C%5C%22%2Fm%2F027b16m%5C%22%5D%5D%5D%2Cnull%2C%5Bnull%2C%5B203%2C100%5D%2C%5Bnull%2C20%2Cnull%2Cnull%2C1%5D%2Cnull%2Cnull%2Cnull%2C%5B%5B%5B1%2C0%2C3%5D%2C%5B2%2C1%2C2%5D%2C%5B2%2C0%2C3%5D%2C%5B8%2C0%2C3%5D%2C%5B10%2C0%2C3%5D%2C%5B10%2C1%2C2%5D%2C%5B10%2C0%2C4%5D%2C%5B9%2C1%2C2%5D%5D%2C1%5D%2Cnull%2C0%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C%5B%5B%5B%5B%5B%5B2%5D%5D%5D%2C%5B195%2C195%5D%2C20%5D%5D%5D%5D%2C%5B%5C%225sOKaZgEoaK-vQ_wxcrRAQ%5C%22%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C81%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C16698%5D%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C%5Bnull%2C1%2Cnull%2C1%5D%5D%22%2Cnull%2C%22generic%22%5D%5D%5D&'

        yield scrapy.Request(
            url = 'https://www.google.com/maps/_/MapsWizUi/data/batchexecute',
            method="POST",
            body=data.encode("utf-8"),
            callback=self.get_id_image,
            meta={"input_data": input_data, "proxy": self.my_proxy},
            headers= headers,
            dont_filter=False,
        )
    
    def get_id_image(self, response):
        input_data = response.meta["input_data"]
        geo_id = input_data["geo_id"]
        # resolved_url = input_data["resolved_url"]
        raw_json = json.loads((response.text).replace(")]}'\n", ""))
        raw_json = safe_extract(raw_json, 0, 2)
        data_raw = []
        if raw_json:
            data_raw = json.loads(raw_json)
            next_token = safe_extract(data_raw, 5)
            if safe_extract(data_raw, 0):
                for index_img in safe_extract(data_raw, 0):
                    # print(safe_extract(index_img, 0))
                    yield scrapy.Request(
                        url= f"https://www.google.com/maps/photometa/v1?authuser=0&hl=vi&pb=!1m4!1smaps_sv.tactile!11m2!2m1!1b1!2m2!1svi!2s!3m5!1m2!1e10!2s{safe_extract(index_img, 0)}!2m1!5s{input_data['geo_id']}!4m61!1e1!1e2!1e3!1e4!1e5!1e6!1e8!1e12!1e17!2m1!1e1!4m1!1i48!5m1!1e1!5m1!1e2!6m1!1e1!6m1!1e2!9m36!1m3!1e2!2b1!3e2!1m3!1e2!2b0!3e3!1m3!1e3!2b1!3e2!1m3!1e3!2b0!3e3!1m3!1e8!2b0!3e3!1m3!1e1!2b0!3e3!1m3!1e4!2b0!3e3!1m3!1e10!2b1!3e2!1m3!1e10!2b0!3e3!11m2!3m1!4b1",
                        callback=self.parse_image,
                        headers=self.headers,
                        meta={
                            "input_data": input_data,
                            "proxy": self.my_proxy,
                            "img_id": safe_extract(index_img, 0)
                        },
                        dont_filter=False,
                    )
            # print(data_raw)
            if next_token:
                headers = {
                    # 'accept': '*/*',
                    # 'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
                    # 'cache-control': 'no-cache',
                    'content-type': 'application/x-www-form-urlencoded;charset=UTF-8',
                    'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
                    'cookie': 'NID=528=Edj-XQ6FeY4qxOVZuSFnz8tcu63rA36abzzSd87T4VE6WBir5CPUoNYyERZ0QjVLXdHQAr-cqopSVFrZYnbe8uydqx-orNUoJsLdhzeoGoJwFJQyURFhYzSN6VLzNRwe9nzG7pQiBwiKiLfkq_1TemhekJ3qXUmZWdSRu5zNu3_PMcXzmqJIy8oO96nnrQmw1kuqgjRdV9mdoMvtB6RjRG0gISqDvKyiQsROZIj6tnsYTOhlbo83QqIuVBNrfrFn_8weWTBwbxlVPt7tGt3VM_YQ9Tz03mL8d-ghku9TsT-E56KXpVIhO65YshcmdrMPkMp9A41QlM6MjgumEqaqED6KiABuL1UB3u0xYWkJxZMSYzDOc0Xh_fqqL2sl1I4mF2OWaYcQUO_GJsymglV3gQGlJXyrEt_XoxtyJQ6nFFY6DzDEZyikKrrpmP3LNEFQUns'
                }
                next_data = f'f.req=%5B%5B%5B%22hspqX%22%2C%22%5B2%2Cnull%2C%5B%5C%22{geo_id.replace(":", "%3A")}%5C%22%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C0%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C%5B%5Bnull%2Cnull%2Cnull%2C%5C%22%2Fm%2F027b16m%5C%22%5D%5D%5D%2Cnull%2C%5Bnull%2C%5B203%2C100%5D%2C%5Bnull%2C20%2C%5C%22{next_token}%5C%22%2Cnull%2C1%5D%2Cnull%2Cnull%2Cnull%2C%5B%5B%5B1%2C0%2C3%5D%2C%5B2%2C1%2C2%5D%2C%5B2%2C0%2C3%5D%2C%5B8%2C0%2C3%5D%2C%5B10%2C0%2C3%5D%2C%5B10%2C1%2C2%5D%2C%5B10%2C0%2C4%5D%2C%5B9%2C1%2C2%5D%5D%2C1%5D%2Cnull%2C0%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C%5B%5B%5B%5B%5B%5B2%5D%5D%5D%2C%5B195%2C195%5D%2C20%5D%5D%5D%5D%2C%5B%5C%22He2KabqkE-a00-kPvbz72Ac%5C%22%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C81%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C16698%5D%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C%5Bnull%2C1%2Cnull%2C1%5D%5D%22%2Cnull%2C%22generic%22%5D%5D%5D&'

                yield scrapy.Request(
                    url = 'https://www.google.com/maps/_/MapsWizUi/data/batchexecute',
                    method="POST",
                    body=next_data.encode("utf-8"),
                    callback=self.get_id_image,
                    meta={"input_data": input_data, "proxy": self.my_proxy},
                    headers= headers,
                    dont_filter=False,
                )
                
    def parse_image(self, response):
        input_data = response.meta["input_data"]
        # resolved_url = input_data["resolved_url"]
        img_id = response.meta["img_id"]
        raw_json = json.loads((response.text).replace(")]}'\n", ""))

        tenant_ids = [t["id"] for t in input_data["tenants"]]        
        created_time = self.parse_date_to_ms_gmt7(safe_extract(raw_json, 1, 0, 6, 7))
        updated_time = self.parse_date_to_ms_gmt7(safe_extract(raw_json, 1, 0, 6, 8))
        inserted_time = int(time.time() * 1000)
        
        if not created_time:
            created_time = inserted_time
            
        if not updated_time:
            updated_time = inserted_time
            
        if updated_time > inserted_time:
            updated_time = inserted_time
            
        if created_time > inserted_time:
            created_time = updated_time
            
        if safe_extract(raw_json, 1, 0, 17, 0, 0):
            data_output = {
                "id": img_id,
                "type": "photo",
                "profile_id": safe_extract(input_data, 'profile_id'),
                "profile_name": safe_extract(input_data, 'name'),
                "profile_type": "person",
                "docType": "Images",
                "channel_name": safe_extract(input_data, 'channel_name'),
                "image_url": safe_extract(raw_json, 1, 0, 17, 0, 0),
                "entry_rowkey": self.generateKey(img_id),
                "tenant_ids": tenant_ids,
                "_tenants": safe_extract(input_data, 'tenants'),
                "category_info": safe_extract(input_data, 'category_info'),
                "inserted_time": inserted_time,
                "created_time": created_time,
                "updated_time": updated_time,
                "author": {
                    "author_id": safe_extract(raw_json, 1, 0, 4, 1, 0, 5),
                    "entry_rowkey": self.generateKey(safe_extract(raw_json, 1, 0, 4, 1, 0, 5)),
                    "author_name": safe_extract(raw_json, 1, 0, 4, 1, 0, 0, 0),
                    "profile_url": self.ensure_https(safe_extract(raw_json, 1, 0, 4, 1, 0, 1)),
                    "avatar": self.ensure_https(safe_extract(raw_json, 1, 0, 4, 1, 0, 2)),
                }
            }
            # if self.check_link(img_id, updated_time) and 
            if data_output:
                yield {'image_review': data_output}
                
            if self.ensure_https(safe_extract(raw_json, 1, 0, 4, 1, 0, 2)):
                img_dict_avata = {
                    "url": self.ensure_https(safe_extract(raw_json, 1, 0, 4, 1, 0, 2)),
                    "image_type": "photo",
                    "media_url": self.ensure_https(safe_extract(raw_json, 1, 0, 4, 1, 0, 2)),
                    "created_time": created_time,
                    "updated_time": updated_time,
                    "profile_id": input_data["profile_id"],
                    "tenant_ids": tenant_ids,
                    "entry_rowkey": self.generateKey(safe_extract(raw_json, 1, 0, 4, 1, 0, 5)),
                    "post_id": safe_extract(raw_json, 1, 0, 4, 1, 0, 5),
                    "channel_name": input_data["channel_name"],
                }
                # if self.check_link(img_id, updated_time) and 
                if img_dict_avata:
                    yield {"image": img_dict_avata}
                    
            if safe_extract(raw_json, 1, 0, 17, 0, 0):    
                img_dict = {
                    "url": safe_extract(raw_json, 1, 0, 17, 0, 0),
                    "image_type": "photo",
                    "media_url": safe_extract(raw_json, 1, 0, 17, 0, 0),
                    "created_time": created_time,
                    "updated_time": updated_time,
                    "profile_id": input_data["profile_id"],
                    "tenant_ids": tenant_ids,
                    "entry_rowkey": self.generateKey(img_id),
                    "post_id": img_id,
                    "channel_name": input_data["channel_name"],
                }
                # if self.check_link(img_id, updated_time) and 
                if img_dict:
                    yield {"image": img_dict}
                    # self.cache_link(img_id, updated_time)
    
    
    def ensure_https(self, url: str, base_url: str = None):
        if not url:
            return None

        url = str(url).strip()

        if url.startswith("http://") or url.startswith("https://"):
            return url

        if url.startswith("//"):
            return "https:" + url

        if base_url and url.startswith("/"):
            return urljoin(base_url, url)

        # fallback: coi như domain trần
        if not url.startswith("http"):
            return "https://" + url

        return url

    def extract_geo_id(self, url):
        match = re.search(r"!1s([^!]+)", url)
        if match:
            return match.group(1)
        return None
    
    def extract_place_name(self, url):
        match = re.search(r"/place/([^/]+)", url)
        if match:
            # decode '+' và các ký tự %xx
            return urllib.parse.unquote_plus(match.group(1))
        return None
    
    def extract_coords_from_url(self, url):
        match = re.search(r"@(-?\d+\.\d+),(-?\d+\.\d+)", url)
        if match:
            lat, lng = match.groups()
            return float(lat), float(lng)
        return None, None

    def generateKey(self, uniqueString):
        md5HexString = hashlib.md5(str(uniqueString).encode("utf-8")).hexdigest()
        return str(int(md5HexString, 16))[:27]

    def normalize_timestamp(self, value):
        try:
            value = int(value)
            if value > 1e13:
                return int(value / 1_000)
            return value
        except:
            return None

    def parse_place_info(self, response):
        input_data = response.meta["input_data"]
        resolved_url = input_data["resolved_url"]
        raw_json = json.loads((response.text).replace(")]}'\n", ""))
            
        other_category = [
            {"name": safe_extract(temp, 0), "total_vote": safe_extract(temp, 3)}
            for temp in safe_extract(raw_json, 6, 186, 2) or []
        ]

        operating_time = [
            {"day": safe_extract(temp, 0), "times": safe_extract(temp, 3, 0, 0)}
            for temp in safe_extract(raw_json, 6, 203, 0) or []
        ]
        name = address = website = category = phone_number = ""
        for x in safe_extract(raw_json, 6, 96, 10, 1, 0) or []:
            icon = safe_extract(x, 2, 0)
            value = safe_extract(x, 2, 1)
            if icon.endswith("storefront_googblue_24dp.png"):
                name = value
            elif icon.endswith("category_googblue_24dp.png"):
                category = value
            elif icon.endswith("location_on_googblue_24dp.png"):
                address = value
            elif icon.endswith("call_googblue_24dp.png"):
                phone_number = (
                    value.replace(" ", "")
                    if isinstance(value, str) and value.lower() != "thêm điện thoại"
                    else ""
                )
            elif icon.endswith("public_googblue_24dp.png"):
                website = (
                    ""
                    if value.lower()
                    in [
                        "add website",
                        "thêm trang web",
                        "địa điểm này đã đóng cửa hoặc không có ở đây",
                    ]
                    else value
                )
        input_data["name"] = name
        if resolved_url:
            lat, lng = self.extract_coords_from_url(resolved_url)
        else:
            lat = input_data["lat"]
            lng = input_data["lng"]

        extra_info = {
            "url": input_data['url'],
            "name": input_data['name'],
            "address": address,
            "website": website,
            "total_rating": safe_extract(raw_json, 6, 4, 7),
            "total_review": safe_extract(raw_json, 6, 4, 8),
            "category": category,
            "description": safe_extract(raw_json, 6, 32, 1, 1),
            "phone_number": phone_number,
            "plus_code": safe_extract(raw_json, 6, 183, 2, 2, 0),
            "other_category": other_category,
            "operating_time": operating_time,
            "latitude": lat,
            "longitude": lng,
        }
        created_time = int(time.time() * 1000)
        profile = {
            "entry_rowkey": input_data["profile_id"],
            "channel_name": input_data["channel_name"],
            "created_time": created_time,
            "crawled_time": created_time,
            "profile_type": "profile",
            "profile_id": input_data["profile_id"],
            "profile_ids": input_data["profile_ids"],
            "docType": ["ProfileExtraInfo"],
            "@timestamp": self.timestamp(created_time),
            "extra_info": extra_info,
        }
        yield {"profile": profile}

        yield scrapy.Request(
            url=self.build_review_url(input_data["geo_id"], ""),
            callback=self.parse_reviews,
            headers=self.headers,
            meta={"token": "", "input_data": input_data, "proxy": self.my_proxy},
            dont_filter=False,
        )
    def timestamp(self, ts_ms):
        dt = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
        iso_time = dt.strftime("%Y-%m-%dT%H:%M:%S.%f") + "000Z"
        return iso_time

    def sent_time_crawl(self, data):
        profile_id = data["profile_id"]
        item = {"doc": {"crawled_time": int(time.time() * 1000)}}
        data["crawled_time"] = int(time.time() * 1000)
        if "update_last_updated_time" in data:
            item["doc"]["last_updated_time"] = data["update_last_updated_time"]
        try:
            self.es.update(
                index=self.settings["ES_INDEX_CRAWLED_TIME"],
                id=profile_id,
                body=item,
                # doc_type="_doc",
            )
        except Exception as ex:
            try:
                self.es.update(
                    index="crawler-profile",
                    id=profile_id,
                    body=item,
                    # doc_type="_doc",
                )
            except Exception as e:
                self.logger.error(
                    f"Update data crawled time to elasticsearch profile id: {profile_id} fail"
                )

    def update_status_source(self, data):
        profile_id = data["profile_id"]
        source_status = data["source_status"]
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:132.0) Gecko/20100101 Firefox/132.0",
            "Accept": "application/json",
            "Accept-Language": "en-US,en;q=0.5",
            "Referer": self.settings["END_POINT_API"],
            "Content-Type": "application/json",
            "Origin": self.settings["END_POINT_API"],
            "DNT": "1",
            "Connection": "keep-alive",
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
        }
        try:
            url = f"{self.settings['END_POINT_API']}/profiles/{profile_id}?apikey={self.settings['API_KEY_APP']}"
            body = {"source_status": source_status}
            res = requests.request(
                method="PATCH",
                headers=headers,
                url=url,
                data=json.dumps(body),
                verify=False,
                proxies={"http": "", "https": ""},
            )
            # self.logger.info(
            #     f"Update source status profile: {profile_id} status: {res.status_code}, res: {res.text}"
            # )

        except Exception as e:
            self.logger.error(f"Update source status profile: {profile_id} fail: {e}")

    def build_review_url(self, geo_id, token):
        token_q = quote(token, safe="") if token else ""
        return f"https://www.google.com/maps/rpc/listugcposts?authuser=0&hl=vi&pb=!1m6!1s{geo_id}!6m4!4m1!1e1!4m1!1e3!2m2!1i10!2s{token_q}!5m2!1sOyAYaL2XIOXLseMPzf3AoQo!7e81!8m9!2b1!3b1!5b1!7b1!12m4!1b1!2b1!4m1!1e1!11m0!13m1!1e2"


    def parse_date_to_ms_gmt7(self, arr):
        if not arr or len(arr) < 3:
            return ""

        y, m, d = arr[:3]

        tz_gmt7 = timezone(timedelta(hours=7))
        dt_gmt7 = datetime(y, m, d, 0, 0, 0, tzinfo=tz_gmt7)

        return int(dt_gmt7.timestamp() * 1000)

    def parse_reviews(self, response):
        input_data = response.meta["input_data"]
        profile_id = input_data.get("profile_id", "")
        nid_value = ""
        try:
        # if True:
            data = json.loads(response.text.split(")]}'\n", 1)[1])
            items = data[2] if data and len(data) > 2 else []
            token = data[1] if data and len(data) > 1 else None
            if items:            
                self.logger.info(
                    f"[CRAWLER-MONITOR] [DATA] [{profile_id}] Number of Posts Found PROFILE_ID {profile_id} POST_SUM {len(items)}"
                )

                for element in items:
                    try:
                        user_id = safe_extract(element, 0, 1, 4, 5, 3)
                        url = safe_extract(element, 0, 4, 3, 0)
                        post_id = self.generateKey(f"{url}_{user_id}")
                        # self.logger.info(f"[CRAWLER-MONITOR] [ITEM] [{profile_id}] Collecting Post PROFILE_ID {profile_id} POST_ID {post_id}")
                        updated_time = self.normalize_timestamp(
                            safe_extract(element, 0, 1, 3)
                        )
                        created_time = self.normalize_timestamp(
                            safe_extract(element, 0, 1, 2)
                        )
                        tenant_ids = [t["id"] for t in input_data["tenants"]]
                        # if post_id in self._post_cache:
                        #     continue
                        # self._post_cache.add(post_id)
                        replyContent = ""
                        try:
                            replyContent = safe_extract(element, 0, 3, 14, 0, 0)
                        except:
                            pass
                        post = {
                            "type": "post",
                            "url": url,
                            "author_id": user_id,
                            "source_type": "",
                            "tags": [],
                            "owner_name": input_data["name"],
                            "tenant_ids": tenant_ids,
                            # "time_text": safe_extract(element, 0, 1, 6),
                            "inserted_time": int(time.time() * 1000),
                            "created_time": created_time,
                            "updated_time": updated_time,
                            "owner_id": input_data["profile_id"],
                            "post_id": post_id,
                            "entry_rowkey": post_id,
                            "flag_crawl_created_time": (
                                1 if safe_extract(element, 0, 1, 2) else 0
                            ),
                            "category_info": input_data["category_info"],
                            "content": safe_extract(element, 0, 2, 15, 0, 0),
                            "reply_content": replyContent,
                            "docType": "Post",
                            "crawler_system": "api-crawler",
                            "reaction_count": safe_extract(element, 0, 4, 6, 1, 0, 1),
                            "_tenants": input_data["tenants"],
                            "owner_type": input_data["type"],
                            "attachments": [],
                            "channel_name": input_data["channel_name"],
                            "author_name": safe_extract(element, 0, 1, 4, 5, 0),
                            "rating": safe_extract(element, 0, 2, 0, 0),
                            "source": "Google",
                            "language": safe_extract(element, 0, 2, 14, 0),
                            # "user_avatar": safe_extract(element, 0, 1, 4, 5, 1),
                            # "user_profile_url": safe_extract(element, 0, 1, 4, 2, 0),
                            # "raw_data": str(element)
                        }

                        if safe_extract(element, 0, 1, 4, 5, 1):
                            post["attachments"].append(
                                {
                                    "width": "",
                                    "url": safe_extract(element, 0, 1, 4, 5, 1),
                                    "ratio": "",
                                    "entry_id": "",
                                    "height": "",
                                    "target_id": "",
                                    "duration": "",
                                    "type": "image",
                                    "target_url": "",
                                    "description": "",
                                    "format": "",
                                }
                            )

                            img_dict_avata = {
                                "url": safe_extract(element, 0, 1, 4, 5, 1),
                                "image_type": "photo",
                                "media_url": safe_extract(element, 0, 1, 4, 5, 1),
                                "created_time": created_time,
                                "updated_time": updated_time,
                                "profile_id": input_data["profile_id"],
                                "tenant_ids": tenant_ids,
                                "entry_rowkey": post_id,
                                "post_id": post_id,
                                "channel_name": input_data["channel_name"],
                            }
                            # if self.check_link(post_id, updated_time) and 
                            if img_dict_avata:
                                yield {"image": img_dict_avata}
                                
                        for temp in safe_extract(element, 0, 2, 2) or []:
                            if temp:
                                try:
                                    image_url = safe_extract(temp, 1, 6, 0)
                                    post["attachments"].append(
                                        {
                                            "width": safe_extract(temp, 1, 6, 2, 0),
                                            "url": image_url,
                                            "ratio": "",
                                            "entry_id": "",
                                            "height": safe_extract(temp, 1, 6, 2, 1),
                                            "target_id": "",
                                            "duration": "",
                                            "type": "image",
                                            "target_url": "",
                                            "description": "",
                                            "format": "",
                                        }
                                    )

                                    img_dict = {
                                        "url": image_url,
                                        "image_type": "photo",
                                        "media_url": image_url,
                                        "created_time": created_time,
                                        "updated_time": updated_time,
                                        "profile_id": input_data["profile_id"],
                                        "tenant_ids": tenant_ids,
                                        "entry_rowkey": post_id,
                                        "post_id": post_id,
                                        "channel_name": input_data["channel_name"],
                                    }
                                    # if self.check_link(post_id, updated_time) and 
                                    if img_dict:
                                        yield {"image": img_dict}
                                        # self.logger.info(f"[REDIS] Đã update hình: {post_id}")
                                    # else:
                                    # self.logger.info(f"[REDIS] Bỏ qua hình cũ hoặc không đủ điều kiện: {post_id}")
                                except Exception as e:
                                    self.logger.error(f"Image parse error: {e}")
                        if post:
                            # and self.check_link(post_id, updated_time):
                            yield {"review": post}
                            # self.cache_link(post_id, updated_time)
                            # yield scrapy.Request(
                            #     url=f'https://www.google.com/locationhistory/preview/mas?authuser=0&hl=vi&pb=%211s{user_id}%212m3%211s%217e81%2115i14414%216m2%214b1%217b1%2110m5%211b1%215b1%219m1%211e3%2111b1%2114m60%211m49%211m5%211m4%211e1%211e3%211e2%211e4%213m5%212m4%213m3%211m2%211i260%212i365%214m1%213i10%2110b1%2111m33%211m3%211e1%212b0%213e3%211m3%211e2%212b1%213e2%211m3%211e2%212b0%213e3%211m3%211e8%212b0%213e3%211m3%211e10%212b0%213e3%211m3%211e10%212b1%213e2%211m3%211e10%212b0%213e4%211m3%211e9%212b1%213e2%212b1%212m5%211e1%211e4%211e5%211e3%211e2%213b1%214b1%215m1%211e1%2117m28%211m6%211m2%211i0%212i0%212m2%211i530%212i768%211m6%211m2%211i974%212i0%212m2%211i1024%212i768%211m6%211m2%211i0%212i0%212m2%211i1024%212i20%211m6%211m2%211i0%212i748%212m2%211i1024%212i768%2141m14%211i10%212m9%212b1%213b1%215b1%217b1%2112m4%211b1%212b1%214m1%211e1%217m2%211m1%211e1',
                            #     callback=self.parse_info_user,
                            #     meta={
                            #         "user_id": user_id,
                            #         "input_data": input_data,
                            #         "proxy": self.my_proxy,
                            #     },
                            #     headers=self.headers,
                            #     dont_filter=False,
                            # )     # else:
                        #     self.logger.info(f"[REDIS] Bỏ qua review cũ hoặc không đủ điều kiện: {post_id}")
                    except Exception as e:
                        self.logger.error(f"Review parse error: {e}")
            else:
                # print('hehehe')
                raw_cookies = response.headers.getlist(b"Set-Cookie")
                for c in raw_cookies:
                    cookie = SimpleCookie()
                    cookie.load(c.decode())

                    if "NID" in cookie:
                        nid_value = cookie["NID"].value
                        # print(nid_value)
                if nid_value:
                    self.headers['cookie'] = f'NID={nid_value}'
                    # print(self.headers)
                    yield scrapy.Request(
                        url=self.build_review_url(input_data["geo_id"], ""),
                        callback=self.parse_reviews,
                        headers=self.headers,
                        meta={"token": token, "input_data": input_data, "proxy": self.my_proxy},
                        dont_filter=True,
                    )            
            if token:
                next_url = self.build_review_url(input_data["geo_id"], token)
                yield scrapy.Request(
                    next_url,
                    callback=self.parse_reviews,
                    meta={
                        "token": token,
                        "input_data": input_data,
                        "proxy": self.my_proxy,
                    },
                    headers=self.headers,
                    dont_filter=False,
                )
            else:
                self.logger.info(
                    f"[CRAWLER-MONITOR] [FINISH] [{profile_id}] Completed data collection PROFILE_ID {profile_id}"
                )
        except Exception as e:
            self.logger.error(
                f"[CRAWLER-MONITOR] [ERROR] [{profile_id}] Failed in process collection profile due to error: {e}"
            )
    def parse_info_user(self, response):
        input_data = response.meta["input_data"]
        user_id = response.meta["user_id"]
        data = json.loads(response.text.split(")]}'\n", 1)[1])
        time_now = int(time.time() * 1000)
        tenant_ids = [t["id"] for t in input_data["tenants"]]
        try:
            info_user = {
                "author_id": user_id,
                "entry_rowkey": user_id,
                "inserted_time": time_now,
                "created_time": time_now,
                "updated_time": time_now,
                "flag_crawl_created_time": 0,
                "crawler_system": "api-crawler",
                "_tenants": input_data["tenants"],
                "source": "Google",
                "channel_name": input_data["channel_name"],
                "author_name": safe_extract(data, 16, 0) or "",
                "author_avatar": safe_extract(data, 16, 1, 6, 0) or "",
                "description": safe_extract(data, 16, 18) or "",
                "local_guide_level": self.get_count(data, 16, 12),
                # "author_url": safe_extract(element, 0, 1, 4, 2, 0),
                "review_count": self.get_count(data, 16, 8, 0, 0, 9),
                "rating_count": self.get_count(data, 16, 8, 0, 1, 9),
                "photo_count": self.get_count(data, 16, 8, 0, 2, 9),
                "video_count": self.get_count(data, 16, 8, 0, 3, 9),
                "caption_count": self.get_count(data, 16, 8, 0, 4, 9),
                "answer_count": self.get_count(data, 16, 8, 0, 5, 9),
                "edit_count": self.get_count(data, 16, 8, 0, 6, 9),
                "report_count": self.get_count(data, 16, 8, 0, 7, 9),
                "added_place_count": self.get_count(data, 16, 8, 0, 8, 9),
                "added_road_count": self.get_count(data, 16, 8, 0, 9, 9),
                "fact_check_count": self.get_count(data, 16, 8, 0, 10, 9),
                "qa_count": self.get_count(data, 16, 8, 0, 11, 9),
                "points": self.get_count(data, 16, 8, 1, 0),
                
            }
            yield {'info_user': info_user}
            
            if safe_extract(data, 16, 1, 6, 0):
                img_dict = {
                    "url": safe_extract(data, 16, 1, 6, 0),
                    "image_type": "photo",
                    "media_url": safe_extract(data, 16, 1, 6, 0),
                    "created_time": time_now,
                    "updated_time": time_now,
                    "profile_id": input_data["profile_id"],
                    "tenant_ids": tenant_ids,
                    "entry_rowkey": user_id,
                    "post_id": user_id,
                    "channel_name": input_data["channel_name"],
                }
                # if self.check_link(post_id, updated_time) and 
                if img_dict:
                    yield {"image": img_dict}
                                        
            review_place = safe_extract(data, 45, 0)
            for info_place in review_place:
                # check location in VietNam
                # 0x31157a4d736a1e5f:0xb03bb0c9e2fe62be
                # if safe_extract(info_place, 4, 30) == "0x31157a4d736a1e5f:0xb03bb0c9e2fe62be":
                geo_id = safe_extract(info_place, 1, 0, 2)
                place_name = safe_extract(info_place, 1, 0, 4)
                input_data_new = {
                    "url": safe_extract(info_place, 4, 17, 0),
                    "source_status_info": [
                        {
                        "id": "K1__NZEBalQ0MVHpkWDl",
                        "name": "Alive",
                        "value": "alive"
                        },
                        {
                        "id": "J1__NZEBalQ0MVHpKWDw",
                        "name": "Crawled",
                        "value": "crawled"
                        }
                    ],
                    "updated_time": time_now,
                    "id": geo_id,
                    "categories": [
                        "ba513527-5e41-4a1e-b713-21d381d7e841|bd1d2340551d510c1e6d1ca7db4bfa81"
                    ],
                    "crawled_time": time_now,
                    "name": place_name,
                    "created_time": time_now,
                    "is_tracking": False,
                    "profile_ids": [geo_id],
                    "social_id": geo_id,
                    "category_info": [
                        {
                        "id": "ba513527-5e41-4a1e-b713-21d381d7e841|bd1d2340551d510c1e6d1ca7db4bfa81",
                        "name": "ba513527-5e41-4a1e-b713-21d381d7e841|bd1d2340551d510c1e6d1ca7db4bfa81",
                        "slug": "ba513527-5e41-4a1e-b713-21d381d7e841|bd1d2340551d510c1e6d1ca7db4bfa81"
                        }
                    ],
                    "profile_id": geo_id,
                    "sensitive": 0,
                    "type": "review",
                    "ttl": 86400,
                    "tenants": [
                        {
                        "id": "9c70933aff6b2a6d08c687a6cbb6b765",
                        "name": "Crawler",
                        "project": "app",
                        "category_ids": []
                        },
                        {
                        "id": "fa9c1465e66f185138e053dbd19932c0",
                        "name": "HCM",
                        "project": "ho_chi_minh",
                        "category_ids": []
                        },
                        {
                        "id": "bd1d2340551d510c1e6d1ca7db4bfa81",
                        "name": "crawler cache",
                        "project": "cache",
                        "category_ids": [
                            "ba513527-5e41-4a1e-b713-21d381d7e841"
                        ]
                        }
                    ],
                    "active": True,
                    "attachments": [],
                    "channel_name": "googlemap",
                    "seed_url": safe_extract(info_place, 4, 17, 0)
                    }
                input_data_new["resolved_url"] = ''
                input_data_new["geo_id"] = geo_id
                input_data_new["place_name"] = place_name
                input_data_new["lat"] = safe_extract(info_place, 1, 0, 3, 2)
                input_data_new["lng"] = safe_extract(info_place, 1, 0, 3, 3)
                yield scrapy.Request(
                    url= f"https://www.google.com/maps/preview/place?authuser=0&hl=vi&pb=!1m16!1s{geo_id}!3m8!1m3!1d9859.777785255488!2d106.6920916!3d10.7795106!3m2!1i842!2i966!4f13.1!4m2!3d10.7759656!4d106.6996476!15m2!1m1!4s/m/02pxf_c!12m4!2m3!1i360!2i120!4i8!13m57!2m2!1i203!2i100!3m2!2i4!5b1!6m6!1m2!1i86!2i86!1m2!1i408!2i240!7m33!1m3!1e1!2b0!3e3!1m3!1e2!2b1!3e2!1m3!1e2!2b0!3e3!1m3!1e8!2b0!3e3!1m3!1e10!2b0!3e3!1m3!1e10!2b1!3e2!1m3!1e10!2b0!3e4!1m3!1e9!2b1!3e2!2b1!9b0!15m8!1m7!1m2!1m1!1e2!2m2!1i195!2i195!3i20!14m2!1snX86afKhCeO8wPAPmpW58Q4!7e81!15m108!1m31!13m9!2b1!3b1!4b1!6i1!8b1!9b1!14b1!20b1!25b1!18m20!3b1!4b1!5b1!6b1!9b1!13b1!14b1!17b1!20b1!21b1!22b1!27m1!1b0!28b0!30b1!32b1!33m1!1b1!34b1!36e2!10m1!8e3!11m1!3e1!14m1!3b0!17b1!20m2!1e3!1e6!24b1!25b1!26b1!27b1!29b1!30m1!2b1!36b1!37b1!39m3!2m2!2i1!3i1!43b1!52b1!55b1!56m1!1b1!61m2!1m1!1e1!65m5!3m4!1m3!1m2!1i224!2i298!72m22!1m8!2b1!5b1!7b1!12m4!1b1!2b1!4m1!1e1!4b1!8m10!1m6!4m1!1e1!4m1!1e3!4m1!1e4!3sother_user_google_review_posts__and__hotel_and_vr_partner_review_posts!6m1!1e1!9b1!89b1!98m3!1b1!2b1!3b1!103b1!113b1!114m3!1b1!2m1!1b1!117b1!122m1!1b1!126b1!127b1!21m28!1m6!1m2!1i0!2i0!2m2!1i530!2i966!1m6!1m2!1i792!2i0!2m2!1i842!2i966!1m6!1m2!1i0!2i0!2m2!1i842!2i20!1m6!1m2!1i0!2i946!2m2!1i842!2i966!22m1!1e81!30m6!3b1!6m1!2b1!7m1!2b1!9b1!34m5!7b1!10b1!14b1!15m1!1b0!37i761!39zQuG6o28gdMOgbmcgVGjDoG5oIHBo4buRIEjhu5MgQ2jDrSBNaW5o&q={place_name}",
                    callback=self.parse_place_info,
                    headers=self.headers,
                    meta={"input_data": input_data_new, "proxy": self.my_proxy},
                    dont_filter=False,
                )
                
                # request get image
                # headers = {
                #     # 'accept': '*/*',
                #     # 'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
                #     # 'cache-control': 'no-cache',
                #     'content-type': 'application/x-www-form-urlencoded;charset=UTF-8',
                #     'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
                #     'cookie': 'NID=528=Edj-XQ6FeY4qxOVZuSFnz8tcu63rA36abzzSd87T4VE6WBir5CPUoNYyERZ0QjVLXdHQAr-cqopSVFrZYnbe8uydqx-orNUoJsLdhzeoGoJwFJQyURFhYzSN6VLzNRwe9nzG7pQiBwiKiLfkq_1TemhekJ3qXUmZWdSRu5zNu3_PMcXzmqJIy8oO96nnrQmw1kuqgjRdV9mdoMvtB6RjRG0gISqDvKyiQsROZIj6tnsYTOhlbo83QqIuVBNrfrFn_8weWTBwbxlVPt7tGt3VM_YQ9Tz03mL8d-ghku9TsT-E56KXpVIhO65YshcmdrMPkMp9A41QlM6MjgumEqaqED6KiABuL1UB3u0xYWkJxZMSYzDOc0Xh_fqqL2sl1I4mF2OWaYcQUO_GJsymglV3gQGlJXyrEt_XoxtyJQ6nFFY6DzDEZyikKrrpmP3LNEFQUns'
                # }
                # data = f'f.req=%5B%5B%5B%22hspqX%22%2C%22%5B2%2Cnull%2C%5B%5C%22{geo_id.replace(":", "%3A")}%5C%22%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C0%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C%5B%5Bnull%2Cnull%2Cnull%2C%5C%22%2Fm%2F027b16m%5C%22%5D%5D%5D%2Cnull%2C%5Bnull%2C%5B203%2C100%5D%2C%5Bnull%2C20%2Cnull%2Cnull%2C1%5D%2Cnull%2Cnull%2Cnull%2C%5B%5B%5B1%2C0%2C3%5D%2C%5B2%2C1%2C2%5D%2C%5B2%2C0%2C3%5D%2C%5B8%2C0%2C3%5D%2C%5B10%2C0%2C3%5D%2C%5B10%2C1%2C2%5D%2C%5B10%2C0%2C4%5D%2C%5B9%2C1%2C2%5D%5D%2C1%5D%2Cnull%2C0%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C%5B%5B%5B%5B%5B%5B2%5D%5D%5D%2C%5B195%2C195%5D%2C20%5D%5D%5D%5D%2C%5B%5C%225sOKaZgEoaK-vQ_wxcrRAQ%5C%22%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C81%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C16698%5D%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2Cnull%2C%5Bnull%2C1%2Cnull%2C1%5D%5D%22%2Cnull%2C%22generic%22%5D%5D%5D&'

                # yield scrapy.Request(
                #     url = 'https://www.google.com/maps/_/MapsWizUi/data/batchexecute',
                #     method="POST",
                #     body=data.encode("utf-8"),
                #     callback=self.get_id_image,
                #     meta={"input_data": input_data_new, "proxy": self.my_proxy},
                #     headers= headers,
                #     dont_filter=False,
                # )
        except Exception as e:
            self.logger.error(
                f"[CRAWLER-MONITOR] [ERROR] [{user_id}] Failed in process collection user_id due to error: {e}"
            )
    def get_count(self, obj, *path):
        val = safe_extract(obj, *path)  # default = ""

        if val == "" or val is None:
            return 0

        if isinstance(val, int):
            return val

        # handle case kiểu "12", "12 reviews"
        match = re.search(r"\d+", str(val))
        return int(match.group()) if match else 0