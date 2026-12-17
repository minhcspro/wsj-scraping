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

from wsj_news.kafka_logging import KafkaLoggingHandler
from scrapy.http import Request
from scrapy.utils.defer import deferred_from_coro
from datetime import timezone, datetime, timedelta
import unicodedata, random
from urllib.parse import urlencode, urlparse, urlunparse
from urllib.parse import urljoin
from w3lib.html import remove_tags, remove_tags_with_content
from wsj_news.decryptor import decrypt_and_decompress

def safe_extract(obj, *path, default=""):
    try:
        for p in path:
            obj = obj[p]
        return obj
    except (KeyError, IndexError, TypeError):
        return default


class WsjSpider(scrapy.Spider):
    name = "wsj_v2"
    allowed_domains = []

    
    COOKIES =  'ca_id=0f7b9586-b922-4403-8396-039962f63385.eJw1kFtv4jAQhf-Ln3GJ7w5PDUraTZeFitKLWlXIju3UuxBY4jRFq_3vdaB9m_nOzNGZ-Qdq_26bdaO2FkzAqts1NRgBp7Z-c_ym87o72iZiu1V-E0FoeIowS8hlPZCLareNatd5E0WKuE21YhAhSyC1VkKNmIHaEpEKSpDDNk6Hg6r-nBakQYwaqVHqhHSUYkKwUZVJsU4dt8JgUynELGdUMac1wtpIJ0VlmZMJGswOu41tweQFXC2LYllcw3Kelw9lfp_Novp4dwPL2yz_KrN5vlyU-XqVTWfF6gv-WkzLWXFuwOsIqC68rYMf7keCiYTzmH4E2lPi5upH3TJ6d72_1Zg_yfnzX-2fUydbujsIdDN9LNAULqDqSHn8-Amzd5rBPppXB6uCNWsVBlvCJeUc0xHwZ8BJIgXBSfz0x_4MGEpPwLfxPvAWwr6djMd931_07e_h8eNq420TwP9P2fGFFA.Sgf2flDRi36EI2rGh411AHeLsHZ3AZP1QAkXMsO_kRyB4zvoV2ErJmWsfhFlSCRP7pa-U7BR_3xCvPTZEKVqoudSWF8UrqW_9m5FJds1zPBtWma_gB-VIYHyFBJkto8IlqPxYZmyIACyMHR9ZDT_Kz6B7G5lf66c6IuitkwPHpRzIhjfsdTxoTXiiwef5T1bV4NxlkQ-pnmiZtqnvuy4TMgHmj5Jp4dUk-23Wpmro5SRhuS4UrCt87Swv6W3-xhl6Ta0mK8XPmKbFRkplfu-RlQurWDn1ykzKN58NP2HtG5V3k3k4-VXj84d_N9DZhYJxHd8Am0a6WyxbGadYkepCw; datadome=5z0ldO~St48TIa4GRdsBs93Ta1h0mY6rd~rLmfBSVLGlyNLUKtEtsYA09QbeMIexmHn6hqRJ9XjfbdALjch9w3xl70UZbXDVh826su1MBn2x86ZILdlQdFzm8ufWvoU0'
    HEADER = {
        'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
        # 'Connection': 'keep-alive',
        'Upgrade-Insecure-Requests': '1',
        'Sec-Fetch-Dest': 'document',
        'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Site': 'none',
        'Sec-Fetch-User': '?1',
        'Priority': 'u=0, i',
        'Pragma': 'no-cache',
        'Cache-Control': 'no-cache',
        'cookie': COOKIES.split(';')[1].strip()
    }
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

    def spider_closed(self, spider):
        print("Crawl finished!")
        
    def start_requests(self):
        self.get_source()
        if self.check_lag:
            self.get_lag_kafka()
        self.logger.info(
            f"[CRAWLER-MONITOR] [{self.name}] [ITEM] [Topic:{self.topic}] Total source: {len(self.queue)}"
        )
        self.headers = self.HEADER.copy()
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
            list_cates = [ "https://www.wsj.com/news/latest-headlines?mod=nav_top_section",
                            "https://www.wsj.com",
                            "https://www.wsj.com/world",
                            "https://www.wsj.com/us-news",
                            "https://www.wsj.com/economy",
                            "https://www.wsj.com/politics",
                            "https://www.wsj.com/finance",
                            "https://www.wsj.com/opinion",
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
    
    def parse_urls(self, response: Response, **kwargs):
        source = response.meta["source"]
        pattern = r'<script[^>]*id="__NEXT_DATA__"[^>]*type="application/json"[^>]*>(.*?)</script>'
        match = re.search(pattern, response.text, re.DOTALL)
        if match:
            json_str = match.group(1).strip()
            data = json.loads(json_str)
            list_urls = self.extract_urls(data)
            # print(list_urls)
            print(f"Length URLS:{len(list_urls)}")
            headers = {
                'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
                'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
                'cache-control': 'no-cache',
                'pragma': 'no-cache',
                'priority': 'u=0, i',
                'referer': 'https://www.google.com/',
                'sec-ch-device-memory': '8',
                'sec-ch-ua': '"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
                'sec-ch-ua-arch': '"x86"',
                'sec-ch-ua-full-version-list': '"Google Chrome";v="135.0.7049.95", "Not-A.Brand";v="8.0.0.0", "Chromium";v="135.0.7049.95"',
                'sec-ch-ua-mobile': '?0',
                'sec-ch-ua-model': '""',
                'sec-ch-ua-platform': '"Linux"',
                'sec-fetch-dest': 'document',
                'sec-fetch-mode': 'navigate',
                'sec-fetch-site': 'same-origin',
                'sec-fetch-user': '?1',
                'upgrade-insecure-requests': '1',
                'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
                'cookie': self.COOKIES,
            }
            # return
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
                    'Cookie': self.COOKIES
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
        script_json = response.css('script#__NEXT_DATA__::text').get()
        if script_json:
            # try:
            url = response.meta.get('url')
            source = response.meta["source"]
            if isinstance(source, bytes):
                source = json.loads(source.decode('utf-8'))
            article_id = response.css('meta[name="article.id"]::attr(content)').get()
            data = json.loads(script_json)
            if not safe_extract(data, 'props', 'pageProps', 'encryptedDataHash'):
                print('ok')
        return                   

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
