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
        self.my_proxy = self.proxy_server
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
        # self.cookies =  f'ca_id=cad61591-29d6-4011-9f59-dfcfb57f3f0f.eJw1kFFT4jAUhf9LngmQNElTnizTqlUWHETZcWeHSZqbGoXC0pTK7Ox_N0X3Lfc7N-fec_-iyp2g3tRqB2iCVu2-rtAAWbVz2_N_Oq_aM9QBw065bQC-FgmhfBxdVT0ZlvtdUNvWmSAyIiDRimNCIMIMQGJNuMEaojiJWUQshdDtj6p8v3yQhnBmpCaJjaVljEYRNao0CdWJFRAbakpFOAjOFLdaE6qNtDIugVs5Jr3Zcb-FBk1-oetlni_zG1zMs-K5yJ7SWVDXj3e4eEiz72c6z5aLItus0uksX33DH4tpMcu_CvR7gFTrXzfe9flJzOOxEGH7AWouG9fXt1XD2ePN4UFT8VPOX_5o95JY2bD9MSZ303VOpniBVRsV5497nJ5YirtgXh5BeTAb5XvbSEgmBGUD5L6ACJNkwmm49MfhAkK-8QW4JuRDr94fmslo1HXdsGve-sOPyq2D2qN_n96rhSo.gi0vP-joAQPbVaTPLESC_dOClpXjRl5nsOlJ3LZyQz61OiA27Em4pocmhIoBsghrShKQtB121w6wgmRPKH-_PBLc4C69b0SMPAzdhVmDF4Msqh7jx62pX1clJXIibI_AeTFMJVDO02gOkakkmBePsq7UZea8Ae96hCnrOLVR3HhnIuteht7yvRWC8hS78xTF6WwrohLwuKluOU_w8-qS5F4eZjaVYrANa-QhmCLY7dqKZojBnTuo73ykHKYtJYmtWksfXLcBX8i1z1Wpckl5LuU_k_pt2G912n0oAszgyqH0vct1sDfde047YXQ9QgxHDAhpWZ-KEgvl3MgDDw9b_w; {self.get_datadome_cached()}'
        self.cookies =  f'ca_id=cad61591-29d6-4011-9f59-dfcfb57f3f0f.eJxFkNtymzAQht9F1yZG6IivggtJaRzscd2TOx1GQoutxOCMEaFpJ-9e4biT0c3u9-_-u6u_aGefoS1b1QCaoU1_bHdogmrV2MPLf1rs-hdoPYZG2YMHruUxjlhIrncjuaqOjVf73hovUswh1ooFGAMJKIAMNGYm0EBELCjBdQS-2p1U9XhukAYzaqTGcS1kTWlESGRUZeJIxzUHYSJTKcyAM6pYrTWOtJG1FBWwWoZ4NDsdD9Ch2U90s86ydXYb5EWaf83TL8nCq98-fwryVZJewqRI18s8LTfJfJFtLvB-Oc8X2VuCfk2Q6t2-dHa8HwvuHxahmKDuvHGrcUg-LJLtiud2-BPeFcmP_YP4vr4Z4O42K7qGyZKr0_KefNxCsfW21QmUA1MqNxoSLinnEZ0g-wbeJ8DvpzOQfsQZ2M5fhvbOPXWz6XQYhquhexi_fFodLLQOvf4D0y2DoQ.Jch1iZcJTbQP2bSFobQQd9qblM0peUihyE9mEakFU3QmIjoCNwYrmxqC1iy9N9W95g9aVXoLBDE6Z4SMsQUDOPXuP3MUIsX0FxVLDBXW11sWS9x0BATRGp09HKquEaC_BFkbNXmzyeLf7nK-NZUm8_UFSkdyNxDQpB_9np90S99rifIFPez-PYnbI1NKsRtthXbVlPlGFv31eWITalnnu_6dHdHs_-Hk_vm5ci_ciq0Vb5U4W4MjVdd7WF4NxdLE6WzD1fsJDbTQGA2OEVu3usIXH5rP5ZcPvSKVhv-LMgiaP9j0ZprqeUy1NrUhFnEbVIMYAj9kqXRGoRrwP3XKAQ;  datadome=SRyQfmC~iG3S9b9w5G9K_mfk4X1eX7qDWIMLJWRV_~xsPBxFpYhUSrJx4J_09CDI6o~JrXGvNSizocBWYyeTs0bTyty7cHpS5pg_H2_mOcNo4oyYFZm3ZSVj9j8~txaG'
        # print(self.cookies)
        # print("-------------------")
        self.logger.info(self.cookies.split(';')[1].strip())
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
            'Accept-Encoding': 'gzip, deflate, br, zstd',
            'Connection': 'keep-alive',
            'Cookie': self.cookies.split(';')[1].strip(),
            'Upgrade-Insecure-Requests': '1',
            'Sec-Fetch-Dest': 'document',
            'Sec-Fetch-Mode': 'navigate',
            'Sec-Fetch-Site': 'none',
            'Sec-Fetch-User': '?1',
            'Priority': 'u=0, i',
            'Pragma': 'no-cache',
            'Cache-Control': 'no-cache'
        }
        # print(self.headers)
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
                yield scrapy.Request(
                    url = url,
                    headers=self.headers,
                    meta={
                        "proxy": self.my_proxy,
                        "source": source,
                    },
                    callback=self.parse_urls,
                    dont_filter=True,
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
    
    # def save_cache(self, data):
    #     """Lưu file JSON với timestamp 13 số"""
    #     payload = {
    #         "timestamp": int(time.time()),  # 13 digits
    #         "datadome": data
    #     }
    #     with open(CACHE_FILE, "w", encoding="utf-8") as f:
    #         json.dump(payload, f, ensure_ascii=False)
            
    # def write_file(self, token, spider_id, filename, data):
    #     url = f"http://127.0.0.1:8080/api/spiders/{spider_id}/files/save"
    #     payload_data = {
    #         "timestamp": int(time.time()),  # 13 digits
    #         "datadome": data
    #     }
    #     payload = json.dumps({
    #         "path": f"/{filename}",
    #         "data": json.dumps(payload_data, ensure_ascii=False)
    #     })
    #     headers = {
    #         'authorization': token,
    #         'content-type': 'application/json',
    #         'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
    #     }
    #     response = requests.request("POST", url, headers=headers, data=payload, verify=False)
    #     print(response.text)

    # def get_datadome_cached(self):
    #     """
    #     - Nếu file không tồn tại → gọi API và tạo file
    #     - Nếu file rỗng/lỗi → gọi API và tạo file
    #     - Nếu file còn hạn < 1 ngày → dùng cache
    #     - Nếu hết hạn ≥ 1 ngày → gọi API và lưu lại
    #     """
    #     cache = self.load_cache()  # có thể trả None

    #     # Nếu file không có hoặc lỗi → gọi API ngay
    #     if not cache or "timestamp" not in cache or "datadome" not in cache:
    #         new_data = self.get_datadome()
    #         self.write_file(self.write_token, "687e15ae2afe3ceceb4baf20", CACHE_FILE, new_data)
    #         return new_data

    #     # Có cache thì check thời gian
    #     try:
    #         last_time = datetime.fromtimestamp(cache["timestamp"])
    #     except Exception:
    #         # timestamp lỗi → refresh cache
    #         new_data = self.get_datadome()
    #         self.write_file(self.write_token, "687e15ae2afe3ceceb4baf20", CACHE_FILE, new_data)
    #         return new_data

    #     # Kiểm tra hạn 1 ngày
    #     now = datetime.now()
    #     if now - last_time < timedelta(days=1):
    #         return cache["datadome"]

    #     # Hết hạn → lấy lại
    #     new_data = self.get_datadome()
    #     self.write_file(self.write_token, "687e15ae2afe3ceceb4baf20", CACHE_FILE, new_data)
    #     return new_data  
                  
    # def get_datadome(self):

    #     url = "https://api-js.datadome.co/js/"

    #     #payload = 'jspl=rUUGqQr8iIXwh5lSo91UQduACEMZE3bq5UoyGto9deLwYC1XA7nSx9kOjHAxTyqO3GN5pZ4LMO-NnZJZSgCFCOZpfXugo8sWgXweXVzugvju-OWXapWZJzDtPT9y7wosf2p9xzPgx4NA4aHByp6wJXH2qt_riGTSzWBY6EjqMoMSJXAxBvJRR8xROLdCOViLvViNRUktMkeYvKDsb23IFUIwzu_hRkvYByYmRFRRTJWgiErCplKW6MqTNTlntKgjkhKcgIY8PN7fr4MCMbVyx2sYVRhNL1mMswwDPYiYuv2mENy9Tc-e8tORHthuhvgXObc3cFRpbWlfTH9cvEJIaWjetALIj9jCVac90MH0_A7luURbKjhaxApHezcGkPE8ZXz4ba6aGeGIcebOwTNbwzgu1eEh1CUFyv2su-Id-hTT0lrOYqwt07l6Sz-hLYFpsmI9YyrI1ShAuGpxMxWmuzoj_DqoBnjV-aey-q1N6vmJJGW1k67vaecithXOXj3K0ExyqGSzOBwWJ1yypmMvQTnnCzSORuv0v2_lTY3nRjdN5BMXXmh9avKIpgyUetF0VN-OF-Q29AEA0dp8209-_5Yy4AL6w363eNpYMH2tMiztvNiIy0KtciZSXcH2SxzH0UwiePuAy1dZbpqJ9mxBPFim2dnWl9C1nimG87aVtauklI_5xJM7ghHn0bOCgYQqcEiXffBfoqZgaCAyacD_5vwVFo_nJX7c16nQD4rAXU_5JT4CTLr-CwdnbBMPq11lPE38nVIRlYg-djJNt0pqS6WK6dCpTpnZfpFdMj2_YChS_IR-tNivKXg8NmtORFn42U-AtyKYn0rYvpyaXtVIgTJ3hGd5MAxA-mNGzWYpHCYwR-0-g5Re8T8Wo6C1heTo6wStnX1Pn8yxaseCWMMH-2icOLmfTzZSQ-zqqGHKIZSeLQBrK9MF6eYLv-RCNayXlgDUjhsPBu7aND18Oq9JJ-rexe3tJ0amSI1PKpLYb3f4moVYGrXV_ziBus5Ct_K7QvjySdnELH6ivBzV8LdHk_li3RG8bkhqyDR-sPFSiKwsL6jE8dCalvA1Xo3fKOKqYgmhvgmQt4t95UG6n-OjWI4FaU50CCk4Zg0xvP-M2DD2p-XF2-iyQNRkO1d2V8c_3R654kMZa33o4Jn900gAQS004WNwhiqXDvzYt2rUT8k5koiqZz6u3QEE-CuR2MyJLXWHOyACp_6rqv3hqdMytT8D-7T3fmkf4HeMq-6TWBwo-AKS24eMxYGliJ6XA_1PydVnJJjexL-KoBDDsA_R9Jr7bGTUvuJzg3TnnncF_NrWfn1EC053_e_k64tKcWrvMaEjM8VRvDtFCFToZTYvxmIjqcMlfo5IdQR180L5tq_7a1E1kTuQq9lcdGa4kIbj4kQHMzt6cTE06UbbY3xa7bPSaliWPifH4q068uOMohl9P5jXCNrT16GVy0VKelG3s01ugi7avLovMlNsU6-Mo4EFAouCgotJy64z6USftzGRyZcBPvylQfomd3-B4ZPpypQ2Wx2HgIo-TfbBW1heUuriXpnmNwa3XTV02ttPKJmLz7Cq9Yuq5YyiRpZGfuh115sKEbgqBYnOqDKC60BQUPCd8-wqaXE3G3X0vBhL0_SI7IvO74GvnpuWJpZ2px2Yf5HCrQJFB2NfL04TeB37RKMzORwr8jELeKbLONQtQqI0uFwCGw_vI6uFv20lSRZOXfW05qM8tpHSMCe55r91zx3ZOCyjdui8J2AGC6kVwYnH8fx0geo54aZsuKfKKHOYNAvpsT_QXKo0roufS2zRcQWNQPYAhy_EWUKaxNj4SnvbMJ1SzlG_tb_Erhv3xlkxjq5vPcncMylq8bQk5jb3MACyDm_-o4tlQbVMmspn2s4UDjKL9hEvYZVT75-jIYaWNds9N7vDKwk9V5EGpqYIaKAg0cgoJEmpRlU7M1nkJ6T7gz8NmW9SS3hI7ojPSalZaaKMIOUnbAmuNR_8l15jZqVAQmZJBortvIOYJRS5AON5WxMvwcwR5WQxb2bSNMM47Uiy-wmLwB2lWAAAqsf-76GDQ2xn5CZtMV8Y50et-QE_OK-qjbM3NGRs1WNO_aVugR3e7NG7gjTMO9wHSj2658xkCDSbU7XTdYvn-S946-8JuNaTVrSsBnrRldG-THD2a5mwpRD_l_2RzcuB4dURTszqxg_jTyniO4zWjTggW-LuEJhSYiYzwMO3__YOUR_GOOGLE_API_KEY6N5_8-FZipyTnz_QVoNClh7-vjxwivGQ1a1nDOM4wTsIDhkl38Jb1toue5S9AolZ2Anu0CHBXggq-6SZDmywhLkBM_Kphr6qjxlB_zqtIlhN63ir3Yju7as2AFqKnMydf_h38yxSWbKSxwGOsGQD_kbnunNKIZ5OuOmYtu5AOS7TiLLTVTULmM7XPEIWYz8OQyO0_2pCNmZNeJFlc41_47J_h3NWdN-jyDTSHtcfu5uLZ_UKJKJvg4OZZGG89cPQzc1l_Sai6GWHwnV2CFXplNHKeHCHCi6sHZl8L5HBETGyujNp6hwxzx3J5VAZuONARYj4VthATkNH0ZEmX3Q0RlUSWkb06eQVHtDnvnN_WuKMs1pi_Va7zGOfX0G4wH5hCxt2CjkgzmrVTnVsza3oNGK-NHLwvV8xtUntPGU3EQbzKWP9ttwNQYcat5-jx39OkO-rgjh5zsMOFsx9l0JiRdDwrq2vbiaJABLyTRBo3xhKIzTgKW9XvfzRnWd0U8HPIxQxrB0RyAOGQNGr8LsEotKWgzqxWhBDsiiC_RdGYdUN9Mylu4n95LI3lqiB-z8NxtaN2cgyz4JFrEIbBl01m0UPS7GRNyqYKPnUqTTCJCwcebTguljUr0sqf9uIfr0aG9LiXxeaMmdh-DLJLyoBFbWKnO-dARQxjCYypnWbD-ISt6HoDgodroz0EuZDkNJihc6eky3a9aPgPEEYBTmNmnJIVokPnDKJqxY_Kg0oOSSA15abVmkl1SDpYiy-YHcRxOMaaJMhvj_XzkVY-o0haoVjtwA9gO2A2T2Q6vmrKA2hxGPr__4YXACEpODHYMGkmjsdH8AcWRdjUdXolusTp8v-7Chmfyq1Cpme3CjNvgbjtNYST5PjzpQ1mZ_2wUEE26yK8Jx4iy2R_TH8t-m8t0I2nj49nk3idmVMKnTmKVU8bu5VFrtVtjZXmYB8feZWmDuTfdLYvAmHBi5fF4j8OwlvwqIbQtQAXnmyy_D9de8UsLTY_uHKLFJOyFIm1fUNlAI6I_LWBGK6jHjP3U5oFU-vOY6FBSnTiuWbkY5g7L8JW0gA3lf07YHT5cS94JkuJIfZqsS-cDS3tf2yV8mBfluMf8thPwXU6H8b91FwFjG0mAk8cSzRb1bKHPpmrCVpQqbYJoBOy-AmXVD4ncadm0oK8fIIIZ407eB2a-Wn5SJF_--bJZUr1MBg-HzJKacNIXlm9svwxDrEL8Hj5Ahl47fta1rusOavyGBgvKzgL9jKoUULld2C2cy9Fbr_tCQtENF-BYb0wR5PW4JD56X2fv159dyv3vLFYyNQp84oYtU_y3F8Gvl2s83BagTARXPCfSveqhEQf1qi-MncQOOrEVXpz320yO_DpJ_1oHWvGckjGo08h5BSS-rBHwBQIYAPw45zevhP42rLcGPyYKfkRGF8yKVf6exYe5Xrjr6w9M4W2rpN_dUCjYMv2CeLUJMbvx89KOfIISrT9ash-zy0INJ3wJknMbfPziDbngNs6VaGOz4X4p0ImyJagExeJfk_NTSHfntuVlCsTgIwhfghoLrPgYAg1_MzKMjnnuwqgWIklL9D78214lgtjOkzEw8IqfIbfoImFn1su03VSvekI7V0FDYwp73fgYUVcvuI_mu4pimyh08GseRRhSLfsEDke1K1m7Xu5dmkSxccJEpZSX4IH7URpovqZYaUcXlQ-C30cuEXWIJ7FTVShg4qY5K4tYkN9BP0kIargr-Or_S8VTPi27GFA0eLdYgK5tO7aQXPEER0Agbhz1ftXhCqHAhtVmqVLd8GsnJ-fZuNr6_f03e-31UfGzyq8lRe5Kgit_emmy9q_2HY22kClwRqdJDC8jeVjLMEY5kpwxhUN0oW-9SO3YSICxCfBThqhWT00nz8uSY01BgzFUr4n3iL7_DZEC4NfjaQccn1q8TjXpIW6YEYuuy_2hgYQjku4-sJMATX2uK6XVdRktuP-KKQ6-pGqa_9MSylbOhM6UQSHZRR7Su8-r8iuXaJqeb1dfMz9OZkLBNI3iLyqIBhiVG2-zmQveKW5mA8C8r7kbec-aEs-NyO86i9HlClUnudiZR4tSpBTuz6v7IGHeIJdnkr-ev5PA2GRbA_gjAY__NgaXeXWioJDWlLAB8bm-GbZiNhCHTFgt_fuzemZBMrkWAM9McTtbMNAdOyo2VD0GZQl0wlWyjJ6NesNAMKJzPnv7P9h-ah_qdIObFO4c3S74JsqfJb0I6jsCtKTjQYYgssir7OcvtUCuMr_3EQzvqXioQFdQPquBXUJqZBQwIlt4rrJ2ttH8hJjSCAsmJrrL5Xw2Hk5PrG90GpL3RHYp2Ym2O398xsEaunxKTBCrnl5HVjEVYkAapKP3WaFoKRrOrlnqYgU26H73ioMCQJOCX-wb_S-cNKjkwhURKTS9ayhlHq_CUI8_2w87Owtky5LAMfORIyCxBNsKjNWwQSiZKIJue4o9p2T68YO4COP0dvjE-d4_6M6LWhXxIIHQ8a5LK6djQCuceJuqTxEJDwS75EP2S-RFdtTZj8rIgu0R9sE2q8yfAmuqYbEGsjsWO6Z4H9OfFNigzvTWYld0W3-Bjdp6aL0_AwI1CGjyNVGFGAAjuAvONZFh1w29cpxxlWQ-dMqwRYodVA-8BcWSOONkcR68F3SPLsTb9qcOLNlp198MsbwqibEnQkpR5TxOmJoSDNX2GclJ5ugG6I-0SVeeDLZKLYRpBtOzdX0yrxmO3InBgBMA9V7wIPJr7ItfH_C9V-kgAlSet3G2akKi8Bd2c6ZNdyQKNtIerntkUgPxgbwRwGnwi88PpbHr4_2TQt8O--ViUJb6yUknlCF4XCB5&eventCounters=%7B%22mousemove%22%3A167%2C%22click%22%3A1%2C%22scroll%22%3A0%2C%22touchstart%22%3A0%2C%22touchend%22%3A0%2C%22touchmove%22%3A0%2C%22keydown%22%3A0%2C%22keyup%22%3A0%7D&jsType=le&cid=oaa7CyBfuY~4C4xVGHniBxVg~eDBss7qBuLJlTFvKHDgnWZRHGPDk~OG1w5GzMVsX4H~fkUBmInv74Tcadra2gd9DbVDHsrIlx1PD~25blVAH2nRd2UGS8KUjtZgNoYm&ddk=D428D51E28968797BC27FB9153435D&responsePage=origin&ddv=5.1.9'
    #     payload = 'jspl=ZCo73vzopGGiW8JRDqXEQKlw1y1pJZ7pZ1bz5k7XOcigjeqK7uGWpTwYq_LCVZEx4RQqxaxkyYtqXHYY-AaVY7up08j0cS2buDV6WG9Lds_NUioLGOT1q24T68zixAmlMom8pSfDv7DaZMtBQ-Tz4VGx_N7pDw_nM1JGRQHO-lAJGgRrtaU6GUd66oWrFpyp_0YOxO7utcAfiOntcr2WCqK-nf0vZV-G7DoZEk-1sAFYvi9TdZJmlFEEciWZjirInjgGorTkBp4GHdleuhRIDdJoXB_fFAOwfZbelABYekg-wPfr3cGT4aFCi3jW5plXOVyV-gzx3xYfjpoyHJ0r-OWS4nZNoloSf3jXy9_W0mfJS2rYLrKVenHA63Vl1sO_QvG-Wiz_v6bxanSR4NJ2We6u0TtZEE5ztSf2zM3xWJyuNbv2L3ZsgUxQQEaGH4UeE7r3e78aF8HfiYGks0iGI-KcLMAa-WbdkIbQQMi1IfN3MiVffQ-X2mQ2ajVxKZkc5XCgHDU4ytsHL5HeQBSPQuvm8wT3Ra2uzqP1rZkrB6eXx8GIWw1iIBVLIaWgBq-6p2bC-lXMANQy9RyVRUxh-P_jlnT3d3lrMayLpWvh-HdaghS36FZtsk2zy7GH9LGbfzrVw7AvDcfDia1OX1iTK9mIKFnHlIJIDt7kt-ldXE6NJC0hLzOXT9Ea2we6w9VVlZAl6nBUkKLIAvaMnD5ZuXefyqZ4QnJBtGc4jVxYJlx8gcXRWu3h2ZK-SdPksH5qK6Whqu5QmA-d8AdDOtYzulIljm76_8Hslanz_nxml9JZ85woDG3k1gIM67yPyqKB7mkCMIaR3XQd1xLNe7Sn-8nV45DFeU8RLyWTTVqZkxqBqhm0lkYWcnPCPsY9lVxEz2SwF4UtGDGNr1HbJ5M3Z1J-_--D-L1zkxjWvRh8xxvMjKuguIDrzxGnor3nAh0WK19RqIFKyiWVQxf-aEWLbBAliGJSwsQlayxcuA-4wJ8VhIUqDARDB98l7KQo2im5crsVvDGGRUFvt9UsmJWncHoHr3RpFYn-0etni_GEOjMwesCby4-PAbNEfFkNMFl0hjyHgPQlqQ3R_Wj4_SfaDcGw5CjQkcdJfLsv9b3EYYigv19geVC1fuLe8Fl6ZUIT01tTblAUidZpTf-o62rIAPvEUl_yMEZz1TyFweo98ISF-3QzqGu5B2eMOYTzmwPuOugovYcrZOt-GLCLtP4yadDxvlW7WOcZiNFggXPgtg6swC5AhAZAXsq4Jhw63anO6IUd5gXOIJz9fZxZ9eAP1izfFRA2FPQj2zOMkVjRkLzc-c3Uei6c6EgN1vFT5FbDJKyyxjv2Aot7m6Z-Q_mqgFsF33a7ltoJKeku3H38dNp10R1-1nj1cQytX5vpe4B_2klO94TGFsM3PsyugbjHl5If0kEae4WucZB8Vpnp-3X1n1j3m7ZQI9t8sL8_levUeVds_sT98N9aA7mxOKG8D26otvLiT-9Vj6A3Rq4acxqAFp78NUlnqR8GNKatoU0i62LgOQNmQEXbbFQuYQXmV83n5DNEyQ-gG_nHbu1RdhXWB-w2z6QeQrBuYIZ6U13lNQgObw3Y-PRaiToTQPLcStlI-x34cWUEQb657qKNEnge0pqg6q-G10QEkAlatsxYfyL1794DpUBbTo6iF4TyLKocuPsvKvemWor_kcxKuK4w5AgmM1Vzgzwiqols_U1dVjNf3HWoIFMDLz7BAAaZL38-lnC_0gw1LXA2Rhzb5do6FVNA4pOrcwobiEgu-_PvMDcgYICPW7-0F6FJ31Uf7owtbLSD8qbBm10fO4cSKFwrGM-xJmx23NtQODNO7VRBbOPuKC7DnRcYfqr6-w_k_Tes5smTFNxk8OoxjghqyJrMJlVExxxiZZssBWGry_0C6eADvH0D8NNqF9ao0pFcXXxlBMsu_9Kvus4lePt2UGC49WVpZAIekszOihXgXS0-Av_XeLASMZNOcpuggViqsoKHK5KlUrIx-2975uM31I8SO6zS4GMn2bo4Fz1SxyW8rzPHkwmOeWdJrHWXf-jOxJIx6_rXpuke-CUfbmmukcvAInZLHsj21wSkDxPUI5zufyf0vX_M4swdv_Uar94wQijq_XtyuVgDRwrEgM0BNtk-u10f4bCorqGchxaKfvdKMYSr45de24cDVGQ50e8sbzFexKv5i6U6W64Q-npHsDyKgLwkKcipF6qXRnI9Sm8H8DDKNSai9dYznqvdMIoQhUshkj9IE59Y6Hkpxu0ZfoZmfnu32lNk8z_tUhGYeQTpJ_Y0jq4HAWr9oA_-l1QW1hKAX4hj50WBNg8TI_DSYdlJM_RyTnyXUcNJNgvUIQ7AX_f4JdBsyDi_gJKObkOiP3GMDroEke7bNRJvlOuVeXTDt2E-k93J7kOQeNM8LC222PorOIeCtDsd9o-hY8BrpjDAMi2V6zDu9CE4-M4eFySW25CZX06ZWi1ZjpIVYmDiHb6SS4QuI3loYOg_1Vvfxva_lxLoMRK-Ar7hxN6sBLbrMjKLojghZlkFPARyg2xpJuEgW2d-loWjyPchHPwJwKq38RCxt2-BOejTGnDSZ_p4oywOrgXZNSM56KrjmB_L_ALqC5mKrYRQkK_ZnR0uqcP5cn_Cu87BVdaaGOT7x8AC0czl8yacQtVBQrQTAVf7yGqs_GuMD4OdXAHiZqpDwXbiA6JXiM5sIIr-B490ilZ9uOXrIxa8pT-anz8VdZYdkCsgOP-MWtgOAMakPbKM8jC-v3Ubs1EF3zrBCKO1mm9JP9nHmKGtJ9TSVZmVCk0B8qaZFnxfrN3N3uZpfx47bcWhcyqJ4a_T5Z0SmAYvXjrvIJ8Gr8X46X_qvqdYjTtu7ayp7Ex5juKRGhFj8NKVkyWzqzn9JxM03JmpS1973cPtwJ2DPRiodE4PBxjqlinjVDfdDbBvaUm-enFWfybqhKhvrxySR6t2S5WTB2QiEwr-x2AvQZzOYmwz6eunsQ5sdjhbt24Rt-TX2Nn3-oJ205VXLLUTMQC1lyugDL4W9wfXEIxG2_kfShS2ulwZKhaYxArMIUffPIY2t2OxugIoXsmREH4zvsD_GvkC9VNBnt6Cl1u_ewk8gubdpEXzDjh8NnT6YbcmJe2GE1E77-xPfLejsaVFQRMLzFS3vHHQZLgXpE7ctxy3SqIa2Ko6QWJ40M5OkwGoAgLTSb9tt3WhMEg8vmjXi3ZT-J2W0EBMAoaKZKA46AjzYKTPTauF3N21WNksWFQnLQjqVZq0rwakgYm7ECGYjGdl8qAdL0Y0hzlt1UY_JRMEtlzxu4AZalXfLL9rmrka8I21x9Wfavvytf0MDPG2Fmif84PBz4qx32aHPpsRtsYdz01iMnIXzbAn4fn0adbbUlULndOJ84IjSEBBvNnHIWcicm2yKutsuybIUkgvEmbWpD7t15W1KP7G5CAUMNPKSfw7GXi5gx3Mu1UmWqyHSWAbv6MSkjrX21OePSivZ72fXAXNkkqn_V149fewKj18Yjts1e4gNx2j_6i2LLm6w_2L_lfPZACE27f-svnR1FJOPDFXKJMFTf_ksCyduAi4gitPwn5pVZ4EO_Ep05YleROkIIupxNVF7BHE7eziQaf6WuQAbtkxp4sOb-37aNEG9Dx21em2VC5Mc4OsjlTRx5QlcHGZ1xg3VpG_HIFMd0O_uHea_tTWRI550_kBVnXjgxhfrcgv0wHRa-FUwQtiLiovEPE-u9Q9PXBtMptxso8BIefkjvo6v4T7Ewey2dMBk9_tbLods0bxj3J7HTRlsHBZ_tykyebgHP7l1NBdvHuPkwK6qBSujD1FVRckJNvj0A0vW6NTDypo49_dUIUUM62yYLDu5rWXAgB03uiTip6mOURxQIbL0NxmJUlLeVeZAPU6mf3IcdbVNlai_hPh8Dnw02fFHKsWYIQOF024ZYHP9eDcymS9V41S_oiImYOMawOHZy9n-VyQnPV1Dyn2NessBDbBevGADbNokoL89i_PfsH4bVSsNJ14yTL2jzra1o8VaVhwmZB57ZzI8FLQSwpH70ibb2th_oz1i1ROdxm23s-yxlcmiUzUXlhnETOz3Ss7XMutAOG1pT27OH8hOE9gTJeS9cEfjU6MsQhPtnORS_zDP0fhPlPnArqeloj8pRQO597hAXWUnPQ4ecAyHSPLMrY7Bao8TI114tSael1et8D3DTfVi6gSMDWtg0Ks2cmHL_hGnVFJ6NJfzAAXw4alfPGfMVaGTYYocfdtb7PNKiwEh6BETy2NT5cCQsxeIxHDtgWYz10qfLOVEFPzvtoX5pIIBzz5DXdWZRwcEAgFURDUBsuS2doayiS15sUV9m4ciNJCyaT6irmpSIY4y2o0HriIDAGWU3Rc41eSSK7squPfpOFEOCT32A3879YyN9bjHWzwTgMNf3GawUIIQ_eHjGbBYKwBCCEtd36nOQxqMgJvIdG9j-pUgfwQs1KYHWwds_nTB53d_e99QGxaGE0Cu3oM_drHxpyw3eMpnRUgd5CuGs_7jRpkSt10bqhnDgrjUP4R0RYyUDBlW9ZZXiX4pUJQ4Yl8ijB1qZAOKAQGVBuer8nnNGkK5T_lkExYwOt50vbkQJ6GVWjEFFJIZagaCu&eventCounters=%5B%5D&jsType=ch&cid=lY~sFnKvaE9xjNM_zIdTd_aUYaEc6uR_s4osBxOKJtMe3wJosYN_rvBdJRWYAKQE4ue2~DyLAkOhDVQNBo2Cz05B~Fpw5Gjy2Wsf~t0Pu_zWQh4VsW3PgBraRjTEzNOU&ddk=D428D51E28968797BC27FB9153435D&Referer=https%253A%252F%252Fwww.wsj.com%252Farticles%252Fventure-capitalists-predict-many-ai-startups-will-get-weeded-out-in-2026-61134d89%253Fmod%253Dpro-venture-capital_latest_article_pos1%2526tpl%253Dvc&request=%252Farticles%252Fventure-capitalists-predict-many-ai-startups-will-get-weeded-out-in-2026-61134d89%253Fmod%253Dpro-venture-capital_latest_article_pos1%2526tpl%253Dvc&responsePage=origin&ddv=5.1.12'
    #     headers = {
    #         'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
    #         'Accept': '*/*',
    #         'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
    #         'Accept-Encoding': 'gzip, deflate, br, zstd',
    #         'Content-type': 'application/x-www-form-urlencoded',
    #         'Origin': 'https://www.wsj.com',
    #         'Referer': 'https://www.wsj.com/',
    #         'Sec-Fetch-Dest': 'empty',
    #         'Sec-Fetch-Mode': 'cors',
    #         'Sec-Fetch-Site': 'cross-site',
    #         'Pragma': 'no-cache',
    #         'Cache-Control': 'no-cache'
    #     }
    #     proxies = {
    #         'http': self.my_proxy,
    #         'https': self.my_proxy
    #     }
    #     try:
    #         response = requests.request("POST", url, headers=headers, data=payload, proxies = proxies)
    #         data_output = json.loads(response.text)
    #         cookie_data = safe_extract(data_output, 'cookie')
    #         if cookie_data:
    #             return cookie_data.split(';')[0]
    #         return ""
    #     except json.JSONDecodeError:
    #         print("[DEBUG] Datadome không trả JSON:")
    #         return ""

        
            
    def parse_urls(self, response: Response, **kwargs):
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
            # headers = {
            #     'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
            #     'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
            #     'cache-control': 'no-cache',
            #     'pragma': 'no-cache',
            #     'referer': 'https://www.google.com/',
            #     'sec-ch-ua': '"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
            #     'sec-ch-ua-mobile': '?0',
            #     'sec-ch-ua-platform': '"Linux"',
            #     'sec-fetch-dest': 'document',
            #     'sec-fetch-mode': 'navigate',
            #     'sec-fetch-site': 'cross-site',
            #     'sec-fetch-user': '?1',
            #     'upgrade-insecure-requests': '1',
            #     'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
            #     'cookie': self.cookies,
            # }
            headers = {
                'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
                'Accept-Encoding': 'gzip, deflate, br, zstd',
                'Connection': 'keep-alive',
                # 'Referer': 'https://www.wsj.com/news/latest-headlines',
                'Cookie': self.cookies,
                'Upgrade-Insecure-Requests': '1',
                'Sec-Fetch-Dest': 'document',
                'Sec-Fetch-Mode': 'navigate',
                'Sec-Fetch-Site': 'same-origin',
                'Sec-Fetch-User': '?1',
                'Priority': 'u=0, i',
                'Pragma': 'no-cache',
                'Cache-Control': 'no-cache'
            }
            if list_urls:
                # list_urls = ["https://www.wsj.com/world/asia/vietnam-is-building-islands-to-challenge-chinas-hold-on-a-vital-waterway-84198231"]
                for url in list_urls:
                    url = self.clean_url(url)
                    if not self.check_link(url) and ("/livecoverage/" not in url):
                        yield scrapy.Request(
                            url=url,
                            headers=headers,
                            meta={
                                "proxy": self.my_proxy,
                                'url': url,
                                "source": source,
                            },
                            callback=self.parse_news,
                            dont_filter=False,
                            errback=self.error_back_start_request,
                        )
            else:
                self.logger.info(
                    f"[{self.name}] INFO [CRAWLER-MONITOR] [FINISH] Can not parse urls"
                )
    def get_document_key(self, url, encryptedDocumentKey, proxies_input):
    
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
                    'Cookie': self.cookies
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
                'owner_name': 'wsj',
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
                        documentKey = self.get_document_key(url, encryptedDocumentKey, self.my_proxy)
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
