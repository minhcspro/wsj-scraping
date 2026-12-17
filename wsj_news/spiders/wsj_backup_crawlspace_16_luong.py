import json, hashlib, re, time
import requests
import scrapy, time
from boilerpy3 import extractors
from elasticsearch import Elasticsearch
from opengraph_py3 import opengraph
from scrapy import signals
from scrapy.http import Response
from scrapy import signals
from pydispatch import dispatcher
from scrapy.utils.project import get_project_settings
import redis, logging
from bs4 import BeautifulSoup
from kafka import KafkaProducer
import kafka
# from wsj_news.items import ParseTime as item_func
from wsj_news.kafka_logging import KafkaLoggingHandler
from scrapy.http import Request
from scrapy.utils.defer import deferred_from_coro
from datetime import timezone, datetime, timedelta
import unicodedata, random
from urllib.parse import urlencode, urlparse, urlunparse
from urllib.parse import urljoin
from w3lib.html import remove_tags, remove_tags_with_content
from wsj_news.decryptor import decrypt_and_decompress
import os
from urllib.parse import quote


CACHE_FILE = "wsj_news/datadome.json"

def safe_extract(obj, *path, default=""):
    try:
        for p in path:
            obj = obj[p]
        return obj
    except (KeyError, IndexError, TypeError):
        return default


class WsjSpider(scrapy.Spider):
    name = "wsj_news"
    allowed_domains = []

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
        self.write_token = self.settings["WRITE_TOKEN"]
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

    def spider_closed(self, spider):
        print("Crawl finished!")
        
    def start_requests(self):
        self.get_source()
        if self.check_lag:
            self.get_lag_kafka()
        self.logger.info(
            f"[CRAWLER-MONITOR] [{self.name}] [ITEM] [Topic:{self.topic}] Total source: {len(self.queue)}"
        )
        self.my_proxy = self.proxy_4g
        # self.queue = [
        #     {
        #     "url": "https://www.wsj.com",
        #     "source_status_info": [
        #         {
        #         "id": "AwstF5QB8WzjqbKC-dr2",
        #         "name": "International",
        #         "value": "international"
        #         },
        #         {
        #         "id": "iPutJpEB8WzjqbKCCHuw",
        #         "name": "Alive",
        #         "value": "alive"
        #         }
        #     ],
        #     "updated_time": 1752750558529,
        #     "id": "988d32c732618bcb5cb901c5dda31255",
        #     "categories": [],
        #     "crawled_time": 1753245039991,
        #     "name": "Wall Street Journal",
        #     "updated_by_id": None,
        #     "@version": "1",
        #     "created_by_id": None,
        #     "@timestamp": "2025-04-08T06:13:00.765937992Z",
        #     "created_time": 1738728877313,
        #     "is_tracking": False,
        #     "social_id": "988d32c732618bcb5cb901c5dda31255",
        #     "category_info": [],
        #     "profile_id": "988d32c732618bcb5cb901c5dda31255",
        #     "sensitive": 0,
        #     "type": "premium_news",
        #     "ttl": 900,
        #     "tenants": [
        #         {
        #         "id": "9c70933aff6b2a6d08c687a6cbb6b765",
        #         "name": "app",
        #         "project": "app",
        #         "category_ids": []
        #         },
        #         {
        #         "id": "bd1d2340551d510c1e6d1ca7db4bfa81",
        #         "name": "cache",
        #         "project": "cache",
        #         "category_ids": []
        #         }
        #     ],
        #     "social_site": None,
        #     "active": True,
        #     "attachments": [],
        #     "channel_name": "news",
        #     "seed_url": "https://www.wsj.com",
        #     "nick_name": None
        #     }
        # ]
        
        self.ca_id = 'ca_id=cad61591-29d6-4011-9f59-dfcfb57f3f0f.eJw1kNtOg0AQht9lr4vtLnuiV1JBg6mtYtVEY8jCDpRKqZZFSozv7tLWu5nvn_nn8IOK8hvqpFZbQFO0and1gUYoV9uy6v_pomh7qC2GrSorC0zNPUzYxL0sBnKR7bZWbdtSW5FiDl6qmIMxuA4FkE6KmXZScIUnqItzArba7FX2cWyQGjOqZYq9XMicUuK6RKtMeyT1cg5CE50pzIAzqlieppikWuZSZMByOcGD2X5XQYOmb-g6DsM4vHGiRRA9R8GTP7fqy-OtE937wTn0F0G8jIJk5c_m4eoM75azaB6eEvQ-Qqo168SUw_1YcCEYwRM-Qs1x46p6yLw-iYL48foL94eu-PJI7y83Hd68vlQ0DsXV3iTNfX1zB5v1q7XN9qAM6ESZwdDlknJO6AiVJ3CeIOyPD59HILGkR1A29jK0NuazmY7HXddddM1mePk4q0qoDfr9A5QXhTQ.H3113IDZal-nyxiu77HIEjLNZ1YSvhwK8QHldnNj4zI9NgA0HLdz9Mz6ef4ePmSh-rLDmPC-iCOth9QGiEnNOmeXJTXS3QAwfWTM5dYNm3_TsU0MrPh6_lhC622rsEI5qkNTZfPFzLqqNKn8RX3zl-PV_rC5wjb4Y3lEbmQoSaRsfWKr2A6zeWAVrbRWzMp5b63u4bkTBxLnsYdfS-t9eO3qH7zAmVMTrc9ctD9vevHRBTdHhFrFAMQd04I8O8omJv3MT59BY7hevkT2wJHjQ2T1e129EvpsxM4GNtKYZeRDz0d3kxg5mooe1EKgBmYhNaUrARYKhWfGS2EyHtPb8w'

        for source in self.queue:
            source_json = json.loads(source)
            # source_json =source
            source_url = (
                source_json["seed_url"]
                if "seed_url" in source_json
                else source_json["url"]
            )

            if "https://" not in source_url and "http://" not in source_url:
                self.logger.info(
                    f"[CRAWLER-MONITOR] [{self.name}] [INFO] [{source_json['profile_id']}] No \"http://\" or \"https://' in url: {source_url}"
                )
                _item = {
                    "profile_id": source_json["profile_id"],
                    # "source_status": ["dead"]
                    "source_status": ["No http/https"],
                }
                self.update_status_source(_item)
                continue
            
            print("Using proxy: ", self.my_proxy)
            self.sent_time_crawl(source_json)
            list_cates = [ "https://www.wsj.com/news/latest-headlines",
                            "https://www.wsj.com",
                            "https://www.wsj.com/world",
                            "https://www.wsj.com/us-news",
                            "https://www.wsj.com/economy",
                            "https://www.wsj.com/politics",
                            "https://www.wsj.com/finance",
                            "https://www.wsj.com/opinion",
                            "https://cn.wsj.com",
                            "https://cn.wsj.com/zh-hans/news/world",
                            "https://cn.wsj.com/zh-hans/news/china",
                            "https://cn.wsj.com/zh-hans/news/markets",
                            "https://cn.wsj.com/zh-hans/news/economy",
                            "https://cn.wsj.com/zh-hans/news/business",
                            "https://cn.wsj.com/zh-hans/news/technology",
                            "https://cn.wsj.com/zh-hans/news/life-arts",
                            "https://cn.wsj.com/zh-hans/news/opinion",
                            "https://jp.wsj.com",
                            "https://jp.wsj.com/news/economy",
                            "https://jp.wsj.com/news/markets",
                            "https://jp.wsj.com/news/business",
                            "https://jp.wsj.com/news/technology",
                            "https://jp.wsj.com/news/world",
                            "https://jp.wsj.com/news/japan",
                            "https://jp.wsj.com/news/opinion",
                            "https://jp.wsj.com/news/life"
                        ]
            for url in list_cates:
                save_datadome = self.get_datadome(self.get_datadome_cached(), url, '[]')
                yield scrapy.Request(
                    url = url,
                    headers={
                        'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
                        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                        'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
                        'Accept-Encoding': 'gzip, deflate, br, zstd',
                        'Connection': 'keep-alive',
                        'Cookie': save_datadome,
                        'Upgrade-Insecure-Requests': '1',
                        'Sec-Fetch-Dest': 'document',
                        'Sec-Fetch-Mode': 'navigate',
                        'Sec-Fetch-Site': 'none',
                        'Sec-Fetch-User': '?1',
                        'Priority': 'u=0, i',
                        'Pragma': 'no-cache',
                        'Cache-Control': 'no-cache'
                    },
                    meta={
                        "proxy": self.my_proxy,
                        "source": source,
                        "save_datadome": save_datadome
                    },
                    callback=self.parse_urls,
                    dont_filter=False,
                    errback=self.error_back_start_request,
                )        
    def extract_urls(self, obj, key="articleUrl"):
        urls = []
        if isinstance(obj, dict):
            for k, v in obj.items():
                if k == key and isinstance(v, str):
                    urls.append(v)
                else:
                    urls.extend(self.extract_urls(v, key))
        elif isinstance(obj, list):
            for item in obj:
                urls.extend(self.extract_urls(item, key))
        return urls
    
    def clean_url(self, url: str) -> str:
        """Bỏ query parameters khỏi URL."""
        parsed = urlparse(url)
        cleaned = parsed._replace(query="", fragment="")
        return urlunparse(cleaned)
    
    def load_cache(self):
        if not os.path.exists(CACHE_FILE):
            return None
        try:
            with open(CACHE_FILE, "r", encoding="utf-8") as f:
                text = f.read().strip()
                if not text:     # file rỗng
                    return None
                return json.loads(text)
        except:
            return None         # file hỏng
    
            
    def write_file(self, token, spider_id, filename, data):
        url = f"http://127.0.0.1:8080/api/spiders/{spider_id}/files/save"
        payload_data = {
            "timestamp": int(time.time()),  # 13 digits
            "datadome": data
        }
        payload = json.dumps({
            "path": f"/{filename}",
            "data": json.dumps(payload_data, ensure_ascii=False)
        })
        headers = {
            'authorization': token,
            'content-type': 'application/json',
            'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
        }
        response = requests.request("POST", url, headers=headers, data=payload, verify=False)
        print(response.text)

    def get_datadome_cached(self):
        
        cache = self.load_cache()  # có thể trả None

        if not cache or "timestamp" not in cache or "datadome" not in cache:
            new_data = self.get_datadome('datadome=DhoWXbRRYiHirLN823Id3CCYPADmuvEELss1S_f9~wLfaK_abZ4AZtK3R_O18m2gStyhLzSzOZ992iCiGmrZDye6TS0AQ45_iqL_WkFtG70bQRQLphp0Z7KZzCDAoHar', 'https://www.wsj.com', '[]')
            self.write_file(self.write_token, "687e15ae2afe3ceceb4baf20", CACHE_FILE, new_data)
            return new_data

        return cache["datadome"]

    def gen_event_counters(
        self,
        mousemove_range=(30, 120),
        scroll_prob=0.3,
        click_prob=0.15,
        key_prob=0.1,
        touch_prob=0.05,
    ):
        counters = {
            "mousemove": random.randint(*mousemove_range),
            "click": 0,
            "scroll": 0,
            "touchstart": 0,
            "touchend": 0,
            "touchmove": 0,
            "keydown": 0,
            "keyup": 0,
        }

        if random.random() < scroll_prob:
            counters["scroll"] = random.randint(1, 6)

        if random.random() < click_prob:
            counters["click"] = random.randint(1, 3)

        if random.random() < key_prob:
            k = random.randint(1, 5)
            counters["keydown"] = k
            counters["keyup"] = k + random.choice([0, 0, 1])

        if random.random() < touch_prob:
            t = random.randint(1, 4)
            counters["touchstart"] = t
            counters["touchmove"] = t + random.randint(0, 3)
            counters["touchend"] = t
            
        event_counters_str = json.dumps(counters, separators=(',', ':'))
        return event_counters_str

             
    def get_datadome(self, datadome, url_ref, eventCounters):
        headers = {
            'accept': '*/*',
            'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
            'cache-control': 'no-cache',
            'content-type': 'application/x-www-form-urlencoded',
            'origin': f'https://{urlparse(url_ref).netloc}',
            'pragma': 'no-cache',
            'priority': 'u=1, i',
            'referer': f'https://{urlparse(url_ref).netloc}/',
            'sec-ch-ua': '"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Linux"',
            'sec-fetch-dest': 'empty',
            'sec-fetch-mode': 'cors',
            'sec-fetch-site': 'cross-site',
            'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
        }
        parsed = urlparse(url_ref)
        path_and_query = parsed.path + "?" + parsed.query
        data = {
            'jspl': 'mKt9W8AREY2iLYuguHJ6O9SWz76owJc2DOa9KYQ9qy9Uj7Od5vQt-8bI0xKM4CcLHsh3x5YXUoSJYxN24aLz3it5c69K5ODkEBJu4W7bBgShCxiO0o5Znw_oIeLp_YJK2MQq5WobLbh4OjndUjspsGlMDBOOFaVhQ9ZAY-T-r21JlcaKCZVcAtAYbTjsUYMtfxDzC9ZEi_0TCx_VWq-ywgz7N00BjdfpccwVSzdZ3rN6PjhY5RxuYebDsi2_-P4UlT_yNYtSu-og3ZeXIlNxDSdZ_WoOXtsqgeXEolsWFRntmlCF3rANzi47bVHHBm8OBtHqP6fF_sDBrYuJYvPqd44Mdg9zbQ4acElqQDC5QQT_BczB3-w9ZD15UKikj0evvANFBeBLoAcHOwZz5AIjF2fBGbcEs5tH0pwV__YHflT6H_XDfCm-XFwO-5D90Qkwderjy3z8AYpJ6xod2WHZU5OicL1_i_HtOazghV0rDxvjb9IzbFFovfPATPQbRuc0-J5gcr7smFrj8vFbk6IbsEDLQeb63-x4AFM5yaev0zkSxbovxtkPoKfUvkJkvrN_N7w3mZyaCJ8PF1R6d7WVEKzk3-huwTVH__m458iH3JxoteEeBAdkQ7JGgUZvAYCI1SnMZDm_LDHauvZDvPAXj2ivHYVVhe1V7p7s7Nw7T1fD6z2v4djTeFfvgrBc_UCsv2sERXd3Ap_KHN5Dp_-FPPGQRUkuXLaxowB5lmazlxQ7BmTH-nDU97BNhgDb9grG_57CGKvPg9N8Xd4zwIhqrs8pgbYFHkgfSkkIrSf4S74BNNbNFweBVAtBR13BuJ9QHILr8LnD20AkJJDBDxr-bYN5BtsfftRB65RwaMfuf-cstGA0wrRWBadJOpWRbn6URk8GHGRu-3S_K7KDIPEi4wfwnz2FLnS0kmra-IKTDAjSNMeaqbpmuHBf32Kwc08m9RtzN9m7QWYyH37My-C2foD910dUWgGb7VM3UYkhVU3xiwpcrc_5rjcsnglZ_gHt4q0yYac84WMkXEYQ3IIBZSr8wsbQFuUf-tVogPim3hrunOHFYWE78K43aSVcXfC8C1qoYTQ3oIsAGELXKGjBizEO_MpufWt8phdcNGZhNS46_DPo5l2c6vbmKKPbib5WPHaxJ-kJpVXGdWx--FtjE13qeOu4O90Fy7wiqQC4ABJh7pcN2j9aDUnxonZhF1IBXB5H7KTBO7q5XLqZqwCogiiyCiMvRqkDwkPqzup4_VPibmTMCX9o5t2pyiVCxeTb5F3lqA1-2BnpFr-svlxyUQwdBZouLHZq98HZiHLBaFMlzTEXXi53Fvl7ILzIm0O5c56sPT-dAIPs1OSZqOYdIWmMc_uxftu5KHZnMNo2czoVpuUWxw0tBZNp1STK9FWSps1uDCWaSyRBu62cK4bJMS_2-__oAp-ZRO6EeS4MaCyMEEE6ICCM58XkmaaLMksgSVKmSn22mHqhVsNtqg1fA9ixTV3si0c5JNKwrZ4KG2kkdir6FhVdt9PCzpXqQn5qc49rvk_UUy1pEMsZg_w4aOTukPnxfzsZ8CkGhlLYXl8LJmwFmC8iP5L8d_QKUb6kGREUjOiV7nZUDvdjv9QU_U2_u1XRzU6DAEvK9pP2KffbjDgvbRRKt1uYawxwXpD2wY5sWlfRs4GDUkK_oFUMJVIA6tRcIhuAJHEowXcB9FmQR-sJNeyJdqTdERLv4BGl4zjpSYMh0VBRt3anMG3SatvwuHUY2Gk_3IY-UkTYXB3lEDdJFZ39SWE8ke0c2AGKXC4l_xYFdpPAt0xKyriWESnYgdGuQFQN99WtRNoU6HMnn8-sQDTsACEzTOx6wloTki9Jl8wSvmq0isZMPYkroaGHNMTXoistEEQ0NMB0IaC9dwkSNS4cWKr0kdDzAnMi7QQs6Quk_obHKxiKmssyKSAYRiM_yUVSvhGMKBWOuv7dHsYeoZ0key3KMQFmqHJdZGzHe3BG1i1p7GI56JDx4MB4azz3m7WAAlHZ4JKGshSGRL5jAetPdsKLKIfm-TuGLCL7ZheYcyGXvAA7EOmSsTJjto03nBVwVFNB5CL9kAT3YbLaLTTGTgI52zGT4LGp6B8J-LE1pQwN_lNS2rEHefa3v1F4zPvuKT9pBtxeGPmQODU3UljS_6EV932z0aj9gPWUD3U10Sxgx1h551sF7GuuTXzMsngWcPp2P3QUewZG9jrgxKvD-tlE4NFHSxLYIT-QeafTmh83zGIuoXvhcSJ1ODY-M7z3nWRvJwzlYOuzGtPbjyHHOVuD8f7B7UjIqYqwt6RZQp-qhkE4nbO84mRerOLplFPUs0LWyjGq14iG7ia5awVKjPJeMEI0mxqwK0EyaJupMpSVKoh6sZBpJxyrAAufXSVNXOy7BMTybBm4Y9UOtb_XMzBhX8rk8CFCuLr1RyUG_sWrr3hw-zf4i247egthfkk-NRo9vj-4rlnFJNXVHmVwVB5LXOaxPmb2GeaA_ebIXAXGgByMJ_LaZ4IK-RFGaEYlnzjBT343-QURBvPdcEULspxpKqc1xzPWmjQnIqi0M8cYmwLdVfKpQeZ6-KAFSSlFAvKSM6wxAAOYvwuGL0aCizKSf0av3UVagdSM9kPs4iO_Jk4PIyrj0xaxlGIJhnvPxQUpg1eOq7SF6_3dz66PmlplEi6xJsqiIug5Dcucfhsk489Z6CTewWEXAtDCsvvGa34COL0WXsSrquiAmWrtl4GgdpmH1WcSNUA5Y9C0s58acHwHeKhIhLbOdLpZ9PV3FmfzxpD8Rsh6vvaHskQqoKM68So6ng5E33xiYxVUcBefKx-bUMhTmBkvVBY2DQB3Qux3f0Qr6lFb4wNn2XAQ2XWP5NDOfHmz5VfHbV9iXJD2SXbOP1uN4wP1aa0UAL1z3CAg4OnFryx4MfnkIxTV3kMnpXLsBRhRjA87IHqwQaPeNeT8O1CCyaANMF9re_1CBu2hV0Y8N-7SZUsg0dvV8sNAClhCLbOsYcbBVip5Iuf4Yi44gtoVZAcEqcONJ4wPzJKuGKIuIn3mpDi4WzUbmgh_D9RomxKiWWuzM-6l-uJkwaiCLHHVPIQ-H2xpmyfptbuWMeVBdjN8GVXT_-mlTMINwCzNmKhSIt9is0RmlKGHVqQVr3WcLvwEqrGqVTeZEW5Go3XHaoLiZii-aEfcn4xA-Wn09Sf75ePtu6Gu5MJxNhSpgXtKGJg2HAEMxLqujCag69Fkg8gFsOBjuCrrol1VA0DBND2ri2y-EPrjRzWCIV11sm1DcGRc00VGGy7mbPjNAffmyPOteevlcP-5ZL_7j2nWET25eQalFIO1Ts38shv42imvfMGWFVXD9GkkscRBKipMOcMsgcwcEHUPsn5I09kR-gauvLs8pjI2eEFlNXfdBQShfqNJMMFA-oIgGaT3mDeR_tzwcIiRxK9_6Qej3rGSmbwXwthDcJY36zEgbk0uWHOMlV1ySaMiHGEPcoY_8klztAwZqDE5BdphEtzRUl5WWDupE7vMVZyHKHjc7KWtpxqDKOVktM9yqPQKTI53pfw6ph1ahg1_S7HoqFC6xvnx3dWj8wgn3D5ybmWTuoOrGLC9yt0kBqN2a28Dpfqai38QXOgaOFoAsOeROz98fVyARkSVMkUbt30iYToyDvsY2e-BRHQZvVWX8O_XveNDqK798A_4_lQRHNzCCqkniNvKH6bPYJe5dkiPSEkrGcKJ7_gmwhpwq3YcQ_KA7FI4pmFbxVzBiEhBaMSQmjgwsyGB5zImwmyCrIJCiXFBG5cZrNL4GuSYwkE3Dhp7wzJArrHyWxbwjfUVYmB4p6Rnf4sDIX9hzUO9W7hmd8TQmLyBArMairhMzlavyY5yRbevcrxE6t6cfwIQp6V4QsDC0gJqzfNTMm5eioHT2VYpRuuZ9x7L2me0OaI2neJMB0MTu491YP5x3Rn8aJRwfBw4V8PCPZ-RdB5JF87B2E4C4t9JLXkIGrQR3qBq5jHJNcW8VY0nRf_oeVphIP5Yf-0uY-8bG2jJF-GqKbMsje2fQXEaeBgdFlYaNKrQ7VO1B-gzHUOwujLocYtgXJhC0XwfBvcggijV9vkVpb9Ag6Sl4O4psHx8070ynIjCrfIdcJiJQVUGGQ13eUF0vyPFrqw58cQBMDiHIRuMQqTeMzhTCDHqQVp587ttCez9FJi8lpVE4dswzspAoQ9UR2RWTA0ZVDTznAlSHVwMb0ZaiVc22uEl4WB3ydhwTmVJt7tb75gVbqx0C4lFBMZS320rvC35kpy5f1ROfGSUXWffG4AjyAGVKJrp_WyCbIGCcF4Vx3YhkBhpGHR8AaiPWpJTDVPdzxH6TGQyhewNsY3pXvqoM5qZrUB6upKWI3Oz2triUAi7vU32qcE1ln1BXV28rnCqMzsLHvBEiTivDf9IY1KN82xD3XGO4JLTUbqnQGYcx_tOH9EzZjfh-kI9fOe8NA7SCoft7Ss1erGRU09apANsP1px2A69TSt9kUcTyvA7T2Qw9Hy4YYmPeTUWTuerN7kPxPthtSj6gvi0t0rmd25_8bAm_ABpSX-YodXfmnwy3_D3wQKX75Jjlm1Ile-Bp_y6m2FmX2pyxSVl-xzl-u4pEtyiU6LRVWduQ7mba3HoMd0R8EFMyht9sjdH5jtxix-acJF1otK6EyvX6WYzkIqsWOYIxhpNkl2lU7xBqgD1CCMeLbPgaXRQw2N2-EMDH2BA9u6f874lE8hyY45Fmtt6zZXRZGth_0-RKoR-StE84jzSepupd-oooSXdMg0Wjn45U82vGuYHJUQI1YjGVGVxl-z7R7-6VJM3XxZOr7C0YiYrf01kh-RiPV6rsMhVyh8L-jrb0a1wVFbds63XPQUzKkNymreQHYXLJ2M53zIy9m-ksC_uVPcm035BolGxjSmuUnN_cL4i1uEHJzLoyzITKVjG-xi03em6P4JxJ_ZedptJ5Oi_7BrNvN2Q_y3g_T9MiE26bsr59DXc6w5vHCIby-0WffSGfQB5_kzBkJT59E8ByBdhP1JlguaqIORnfgwzFeJPnIpN6kHDXsFAqZwC4k6QcotcMpRneuSY8wSctZV5RDqIdsPBvCQBYRD7t9pCSKZyPBmfJ_6cUEDSSwE9l5nnt4QEENAtynWRaNj6m8abQUfsc-GiaRHbiqqHlNo_6RyENubPCcnP3XuVXfqrJYJ86oK8pZmUumiRcdJuRpmC7ddAEdRRso1GiHya42CpZ-LoP5dz6fk6tpdTFK4iWRf3o8yh5AI9UJyERjGLT6rYZ5NfZUVzMGETD_wTh4qnc0C_oeEbh-8uXDfVOMlRBN6wj8x0st99o_cRoivOuqYQjI1Sq5LL3Ote3tiHEs2TGre4Dgiq-wvm2ylwpvvjlPFcgcy7Cl0-JMM-Nq1XVcKMiNEqbPkQF0s3xUCKs8ui2UOYk-13v1UG7935JcUGwWtKMH5V8V_vRy_I5Iq5LQBh6yhZ1YFL',
            'eventCounters': eventCounters,
            'jsType': 'ch',
            'cid': datadome, #.replace("datadome=", "")
            'ddk': 'D428D51E28968797BC27FB9153435D',
            'Referer': quote(url_ref, safe=""),
            'request': quote(path_and_query, safe=""),
            'responsePage': 'origin',
            'ddv': '5.1.13',
        }
        proxies = {
            'http': self.my_proxy,
            'https': self.my_proxy
        }
        try:
            response = requests.request("POST", 'https://api-js.datadome.co/js/', headers=headers, data=data, proxies = proxies)
            data_output = json.loads(response.text)
            cookie_data = safe_extract(data_output, 'cookie')
            if cookie_data:
                new_datadome = cookie_data.split(';')[0]
                if new_datadome:
                    self.write_file(self.write_token, "687e15ae2afe3ceceb4baf20", CACHE_FILE, new_datadome)
                    return new_datadome
                else:
                    return self.get_datadome_cached()
            return ""
        except json.JSONDecodeError:
            print("[DEBUG] Datadome không trả JSON:")
            return ""

        
            
    def parse_urls(self, response: Response, **kwargs):
        save_datadome= response.meta["save_datadome"]
        source = response.meta["source"]
        if isinstance(source, bytes):
            source = json.loads(source.decode('utf-8'))
        pattern = r'<script[^>]*id="__NEXT_DATA__"[^>]*type="application/json"[^>]*>(.*?)</script>'
        match = re.search(pattern, response.text, re.DOTALL)
        if match:
            json_str = match.group(1).strip()
            data = json.loads(json_str)
            list_urls = self.extract_urls(data)
            # print(list_urls)
            self.logger.info(f"Length URLS: {len(list_urls)}")
            if list_urls:
                # list_urls = ["https://www.wsj.com/world/asia/vietnam-is-building-islands-to-challenge-chinas-hold-on-a-vital-waterway-84198231"]
                for url in list_urls:
                    url = self.clean_url(url)
                    if not self.check_link(url) and ("/livecoverage/" not in url):
                        cookie_save = f'{self.ca_id}; {self.get_datadome(save_datadome, url, "[]")}'
                        yield scrapy.Request(
                            url=url,
                            headers= {
                                'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
                                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                                'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
                                'Accept-Encoding': 'gzip, deflate, br, zstd',
                                'Connection': 'keep-alive',
                                # 'Referer': 'https://www.wsj.com/news/latest-headlines',
                                'Cookie': cookie_save,
                                'Upgrade-Insecure-Requests': '1',
                                'Sec-Fetch-Dest': 'document',
                                'Sec-Fetch-Mode': 'navigate',
                                'Sec-Fetch-Site': 'same-origin',
                                'Sec-Fetch-User': '?1',
                                'Priority': 'u=0, i',
                                'Pragma': 'no-cache',
                                'Cache-Control': 'no-cache'
                            },
                            meta={
                                "proxy": self.my_proxy,
                                'url': url,
                                "source": source,
                                "cookie_save": cookie_save,
                            },
                            callback=self.parse_news,
                            dont_filter=False,
                            errback=self.error_back_start_request,
                        )
            else:
                self.logger.info(
                    f"[{self.name}] INFO [CRAWLER-MONITOR] [FINISH] Can not parse urls"
                )
    def get_document_key(self, url, encryptedDocumentKey, proxies_input, cookie_save):
    
        proxies = {"http": proxies_input, "https": proxies_input}
        match = re.search(r'https://www\.wsj\.com(/[^?]+(?:\?[^ ]*)?)', url)
        if match:
            x_original_url = match.group(1)
            response = requests.get(
                url='https://www.wsj.com/client',
                headers = {
                    'accept': '*/*',
                    'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
                    'cache-control': 'no-cache',
                    'pragma': 'no-cache',
                    'priority': 'u=1, i',
                    'sec-ch-device-memory': '8',
                    'sec-ch-ua': '"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
                    'sec-ch-ua-arch': '"x86"',
                    'sec-ch-ua-full-version-list': '"Google Chrome";v="135.0.7049.95", "Not-A.Brand";v="8.0.0.0", "Chromium";v="135.0.7049.95"',
                    'sec-ch-ua-mobile': '?0',
                    'sec-ch-ua-model': '""',
                    'sec-ch-ua-platform': '"Linux"',
                    'sec-fetch-dest': 'empty',
                    'sec-fetch-mode': 'cors',
                    'sec-fetch-site': 'same-origin',
                    'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
                    'x-encrypted-document-key': encryptedDocumentKey,
                    'x-original-host': 'www.wsj.com',
                    'x-original-url': x_original_url,
                    'Cookie': cookie_save,
                },
                proxies=proxies,
            )

            if response.status_code != 200:
                print(
                    f"GET request failed. Response: {response.status_code} {response.reason}"
                )
            data = json.loads(response.text)
            return data['documentKey']
        return ''
        
    def convert_text_to_slug(self, text):
        text = text.replace('Đ', 'D').replace('đ', 'd')
        normalized = unicodedata.normalize('NFKD', text)
        ascii_text = (normalized.encode('ascii', 'ignore').decode('ascii')).lower() 
        text = re.sub(r'[^a-z0-9 ]+', '', ascii_text)
        text = re.sub(r'\s+', '_', text)
        return text.strip('_')
    
    def extract_dimensions_and_id(self, url):
        width_match = re.search(r'width=(\d+)', url)
        height_match = re.search(r'height=(\d+)', url)
        id_match = re.search(r'im-(\d+)', url)  # chỉ lấy số sau "im-"

        return {
            "id": int(id_match.group(1)) if id_match else "",
            "width": int(width_match.group(1)) if width_match else "",
            "height": int(height_match.group(1)) if height_match else ""
        }
    def format_time(self, iso_string):
        if iso_string is None:
            return None

        # Parse chuỗi ISO format
        dt = datetime.strptime(iso_string, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)

        # Chuyển về Unix timestamp (giây), rồi nhân 1000 để thành mili-giây (13 số)
        timestamp_ms = int(dt.timestamp() * 1000)
        return timestamp_ms
        
    def parse_news(self, response: Response, **kwargs):
        try:
            # section = response.css('meta[name="article.section"]::attr(content)').get()
            section = response.css('span.css-okwzth-ProLabel::text').get()
            url = response.meta.get('url')
            article_id = response.css('meta[name="article.id"]::attr(content)').get()
            source = response.meta["source"]
            if isinstance(source, bytes):
                source = json.loads(source.decode('utf-8'))
            cookie_save = response.meta["cookie_save"]
            category = response.css('ol.css-1noupi4-List li span.css-1kpf5zm::text').getall()
            selector_category_info = []
            for text in category:
                slug = self.convert_text_to_slug(text)
                slug_id = self.generateKey(slug)
                
                selector_category_info.append({
                    "text": text,
                    "slug_id": slug_id,
                    "slug": slug,
                })
                
            title = response.css('meta[property="og:title"]::attr(content)').get()
            description = response.css('meta[property="og:description"]::attr(content)').get()
            paragraphs = response.css('p[data-type="paragraph"]')
            created_time = self.format_time(response.css('meta[name="article.created"]::attr(content)').get())
            updated_time = self.format_time(response.css('meta[name="article.updated"]::attr(content)').get())
            if created_time:
                flag_crawl_created_time = 1
            else:
                flag_crawl_created_time = 0
            author = response.css('meta[name="author"]::attr(content)').get()
            if not author:
                author = "wsj"
            tenant_ids = [t["id"] for t in source["tenants"]]   
            
            output = {
                'comment_count': 0,
                'view_count': 0,
                'url': url,
                'docType': 'Post',
                'share_count': 0,
                'source_type': source.get('source_type', ""),
                'description': description,
                '_tags': [],
                'selector_category_info': selector_category_info,
                'tags': [],
                'channel_name': source["channel_name"],
                'tenant_ids': tenant_ids,
                'category_info': source.get('category_info'),
                'title': title,
                'type': 'post',
                'created_time': created_time,
                # 'attachments': attachments,
                'updated_time': updated_time,
                '_tenants': source['tenants'],
                'inserted_time': int(datetime.now(timezone.utc).timestamp() * 1000),
                'owner_id': source['profile_id'],
                'post_id': article_id,
                'flag_crawl_created_time': flag_crawl_created_time,
                'owner_name': source['name'],
                'reaction_count': 0,
                'collect_count': 0,
                # 'content':full_text,
                'entry_rowkey': self.generateKey(article_id + '_' + url),
                'crawler_system': 'api-crawler',
                'post_author': author,
                'author_name': source['name'],
                'owner_type': 'news',
                'author_id':source['profile_id'],
            }

            if (section is None or section.lower() != "wsj pro"): 
                content = []
                for p in paragraphs:
                    html = p.get()
                    html = html.replace('<br data-type="Break">', '\n') 
                    html = remove_tags_with_content(html, which_ones=('style', 'script'))
                    text = remove_tags(html).strip()
                    content.append(text)

                # Nếu muốn nối lại:
                full_text = '\n'.join(content)
                output['content'] =  full_text
                
                images = response.css('''
                    section figure picture img::attr(src),
                    div.ai2html_export img::attr(src)
                ''').getall()
                
                # print(len(images))
                
                caption_images = response.css('''
                    figcaption span.e1m33gv80::text,
                    div.djai2html-foot p::text,
                    div.djai2html-foot tspan::text
                ''').getall()
                
                attachments = []
                for image, caption in zip(images,caption_images):
                    if not image.startswith("http"):
                        continue
                    temp_attachment =  self.extract_dimensions_and_id(image)
                    attachment = {
                        'format': "",
                        'type': 'image',
                        'width': temp_attachment['width'],
                        'target_url': image,
                        'entry_id': temp_attachment['id'],
                        'target_id': temp_attachment['id'],
                        'url': image,
                        'ratio': "",
                        'description': caption,
                        'duration': "",
                        'height': temp_attachment['height'],
                    }
                    attachments.append(attachment)
                    img_dict = {
                        "url": image,
                        "image_type": "photo",
                        "media_url": "",
                        "created_time": created_time,
                        "updated_time": updated_time,
                        "profile_id": source["profile_id"],
                        "tenant_ids": tenant_ids,
                        "entry_rowkey": self.generateKey(article_id + '_' + url),
                        "post_id": article_id,
                        "channel_name": source["channel_name"],
                    }
                    image_dict = {"image": img_dict}
                    yield image_dict
                output['attachments'] = attachments
                # self.logger.info(
                #     f"[CRAWLER-MONITOR] [{self.name}] [INFO] [{self.generateKey(article_id + '_' + url)}] OK"
                # )
                yield {'news': output}
                
                key = hashlib.md5(url.encode("utf-8")).hexdigest()
                set_name = (
                f"{self.settings['REDIS_CACHE_LINK']}:{str(source['profile_id'])}"
                )
                self.cache_link(set_name, key, int(datetime.now(timezone.utc).timestamp() * 1000))
                # self.cache_link(url, updated_time)
                
            elif (section.lower() == "wsj pro"):
                script_json = response.css('script#__NEXT_DATA__::text').get()
                if script_json:
                    try:
                        data = json.loads(script_json)
                        iv = safe_extract(data, 'props', 'pageProps', 'encryptedDataHash', 'iv')
                        content = safe_extract(data, 'props', 'pageProps', 'encryptedDataHash', 'content')
                        encryptedDocumentKey = safe_extract(data, 'props', 'pageProps', 'encryptedDocumentKey')
                        documentKey = self.get_document_key(url, encryptedDocumentKey, self.my_proxy, cookie_save)
                        # print(f'documentKey {documentKey}')
                        if documentKey:
                            decrypted_json_str = decrypt_and_decompress(content, iv, documentKey)
                            data = json.loads(decrypted_json_str)
                            # print(data)
                            output_content = ''
                            block_paragraph = []
                            attachments = []
                            for block in data:
                                if safe_extract(block, 'type') == 'paragraph':
                                    block_text= []
                                    for block_content in safe_extract(block, 'content'):
                                        block_text.append(safe_extract(block_content, 'text'))
                                    block_paragraph.append(''.join(block_text))
                                elif safe_extract(block, 'type') == 'image':
                                    id_match = re.search(r'im-(\d+)', safe_extract(block, 'properties', 'imPhotoId'))
                                    target_id = int(id_match.group(1)) if id_match else ""
                                    attachment = {
                                        'format': "",
                                        'type': safe_extract(block, 'type'),
                                        'width': safe_extract(block, 'width'),
                                        'target_url': safe_extract(block, 'name'),
                                        'entry_id': target_id,
                                        'target_id': target_id,
                                        'url': safe_extract(block, 'name'),
                                        'ratio': "",
                                        'description': safe_extract(block, 'caption'),
                                        'duration': "",
                                        'height': safe_extract(block, 'height'),
                                    }
                                    attachments.append(attachment)
                                    img_dict = {
                                        "url": safe_extract(block, 'name'),
                                        "image_type": "photo",
                                        "media_url": "",
                                        "created_time": created_time,
                                        "updated_time": updated_time,
                                        "profile_id": source["profile_id"],
                                        "tenant_ids": tenant_ids,
                                        "entry_rowkey": self.generateKey(article_id + '_' + url),
                                        "post_id": article_id,
                                        "channel_name": source["channel_name"],
                                    }
                                    image_dict = {"image": img_dict}
                                    yield image_dict
                            output_content = '\n\n'.join(block_paragraph)
                            output['content'] =  output_content
                            output['attachments'] = attachments
                            # self.logger.info(
                            #     f"[CRAWLER-MONITOR] [{self.name}] [INFO] [{self.generateKey(article_id + '_' + url)}] OK"
                            # )
                            yield {'news': output}
                            
                            key = hashlib.md5(url.encode("utf-8")).hexdigest()
                            profile_id = source['profile_id']
                            redis_cache = self.settings["REDIS_CACHE_LINK"]
                            set_name = f"{redis_cache}:{profile_id}"
                            self.cache_link(set_name, key, int(datetime.now(timezone.utc).timestamp() * 1000))
                            # self.cache_link(url, updated_time)
                        else:
                            self.logger.info(
                            f"[{self.name}] INFO [CRAWLER-MONITOR] [FINISH] Can not parse WSJ pro {url}"
                        )
                    except json.JSONDecodeError:
                        self.logger.warning("Không thể decode JSON từ __NEXT_DATA__")  
                else:
                    self.logger.warning("__NEXT_DATA__ script not found")   
            else:
                self.logger.info(
                    f"[{self.name}] INFO [CRAWLER-MONITOR] [FINISH] Can not parse {url}"
                )
        except Exception as e:
            self.logger.error(
                f"[{self.name}] [CRAWLER-MONITOR] [FINISH] Cannot parse {url} | Error: {e}"
            )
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



    def error_back(self, response):
        self.proxy = random.choice(self.settings["PROXY"])
        try:
            url_error = response.url
        except:
            try:
                url_error = response.request.url
            except:
                url_error = "unknow"
        self.logger.error(
            f"[CRAWLER-MONITOR] [{self.name}] [ERROR] Request to file error_back {url_error}"
        )
        source = response.request.meta["source"]
        if "num_retry" not in source:
            num_retry = 0
        else:
            num_retry = source["num_retry"]
        num_retry += 1
        source["num_retry"] = num_retry
        source["topic"] = self.topic_retry
        try:
            status_code = response.value.response.status
        except:
            status_code = 429
        if "item" in response.request.meta:
            yield response.request.meta["item"]
        elif (
            num_retry < 3
            and status_code != 404
            and self.topic != "crawler-images-incoming-force-album"
        ):
            yield source
        else:
            pass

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
                api_version=(2, 6),
            )
            #test bug
            # self.logger.info(f"Subscribing to topic: {self.topic} (type={type(self.topic)})")
            consumers.subscribe([self.topic])
            messages = consumers.poll(50000, 1)#70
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
            self.logger.info(
                f"Update source status profile: {profile_id} status: {res.status_code}, res: {res.text}"
            )

        except Exception as e:
            self.logger.error(f"Update source status profile: {profile_id} fail: {e}")

    def error_back_start_request(self, response):
        source_json = response.request.meta["source"]
        check_dead = None
        try:
            status = int(response.status)
            if status >= 400 and status < 500:
                check_dead = True
        except:
            pass
        if check_dead:
            _item = {"profile_id": source_json["profile_id"], "source_status": ["dead"]}
            self.update_status_source(_item)

    def fetch_and_process(crawler, url, callback, meta, headers):
        # Create a Scrapy request
        request = Request(url=url, callback=callback, meta=meta, headers=headers)

        # Use the crawler's downloader to fetch the response
        response = crawler.engine.download(request, crawler.spider)

        # Execute the callback manually with the fetched response
        if callable(callback):
            deferred_from_coro(callback(response))

    def cache_link(self, set_name, key, data):
        try:
            result = self.redis_conn.hset(set_name, key, data)
            self.redis_conn.hexpire(set_name, 30 * 24 * 60 * 60, key)
            return result
        except Exception as e:
            raise Exception(e)
            return False

    def check_link(self, key):
        try:
            set_name = f"{self.redis_cache}:wsj_news"
            status = self.redis_conn.hget(set_name, key)
            if status:
                return status
        except Exception:
            pass
        return False

    def generateKey(self, uniqueString):
        md5HexString = hashlib.md5(str(uniqueString).encode("utf-8")).hexdigest()
        return str(int(md5HexString, 16))[:27]
