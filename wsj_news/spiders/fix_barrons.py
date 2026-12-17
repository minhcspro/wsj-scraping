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
from itertools import zip_longest
from pathlib import PurePosixPath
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
import secrets
import base64
from requests.exceptions import ProxyError, Timeout, ConnectionError

CACHE_FILE = "wsj_news/datadome.json"

def safe_extract(obj, *path, default=""):
    try:
        for p in path:
            obj = obj[p]
        return obj
    except (KeyError, IndexError, TypeError):
        return default


class WsjSpider(scrapy.Spider):
    name = "fix_barrons"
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
        
        # self.proxy_list, self.proxy_index = self.load_proxy_pool()
        # self.my_proxy = self.proxy_list[self.proxy_index - 1]

        # self.proxy_index += 1
        # if self.proxy_index > len(self.proxy_list):
        #     self.proxy_index = 1

        # self.save_proxy_index(self.write_token, "687e15ae2afe3ceceb4baf20", "wsj_news/proxy_pool.json")

        # self.logger.info(f"[PROXY] Using {self.my_proxy}")
        
        # self.queue = [
        #     {
        #     "url": "https://www.barrons.com",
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
        #     "name": "Test",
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
        #     "seed_url": "https://www.barrons.com",
        #     "nick_name": None
        #     }
        # ]
        
        self.ca_id = 'ca_id=cad61591-29d6-4011-9f59-dfcfb57f3f0f.eJxFkdtum0AQht9lr03sPbAHXxUXYpE6uCWOnaaq0LK7YBLAqVnq2lXfvQtO1ZvRzPfP_NLM_AZl9dO0WSsbA-Zg0x_aEkxAIZuqPv-jSdmfTeuwaWRVO2BbKiDyZ_hDOZAbdWic2veVdiKB1Ihc-h6EBnvEGO7l0NdebjATjGBYIOO67VGq13GAa-gTzXMoCsYLQhDGSEulBcpFQQ3TSCsJfUN9Iv0izyHKNS84U8Yv-AwOZsdDbTow_wZu0yhKo6UXJ2G8jcPHYOXU3cOdF38Owvc0SMJ0HYfZJlisos07vF8v4lV0LVy83_0niyBN18nDla6TVZxE13z0_D4Bsrf7zFbDrSBjGLMZFHQCunG716cfWon4Eqo4-JhpujuXwdfl875ro0-XLbFfSngJ_LZ-hofbrW2WzlodjbRGZ9IOhphyQikiE1BdAWOcQiiQ-8evtxFwJPAIqs5dAeytfevm0-npdLo5dS_De6aqrkxrwZ-_oZCP2w.Mi5XOtELbxOigjAM5EoLVwnhIy87_tyZq-5ho6VLC1QCEpdhe4AuGytxwvsDfftxEq6JCu37YYiyUVAChIxajXIIybupw6IenV8CytjgF0V0pwyLqzWKqa9C1Ck7nPIvA4uS9hpiIXrmSukA-5ADK2fGWr76B603jfvAM8yXiZzSSVbFT1XczU8KASJhHji-wF5B9hUNl_KFV93EjlLAASVzGQxCgJJEFs7awDx6KIyCYd6y4rdK5U02AHguCELLrJ9z_Lw1uiOt4C-hDK6M5a1gaXHSdydf_dDsKgXEfhH6TRuaZnljva4YeiaW2xzhOj7uHqULcnRtFe9riyrfig'
        # self.save_datadome = self.get_datadome("https://www.wsj.com", '[]')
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
            # list_cates = [ 
            #               "https://www.barrons.com",
            #             #   "https://www.barrons.com/news"
            #             ]
            # for url in list_cates:
            #     save_datadome = self.get_datadome(url, '[]')
            #     if not "/buyside/" in url and not "/video/" in url:
            #         yield scrapy.Request(
            #             url = url,
            #             # headers={
            #             #     'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
            #             #     'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            #             #     'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
            #             #     'Accept-Encoding': 'gzip, deflate, br, zstd',
            #             #     # 'Connection': 'keep-alive',
            #             #     'Cookie': self.save_datadome,
            #             #     'Upgrade-Insecure-Requests': '1',
            #             #     'Sec-Fetch-Dest': 'document',
            #             #     'Sec-Fetch-Mode': 'navigate',
            #             #     'Sec-Fetch-Site': 'none',
            #             #     'Sec-Fetch-User': '?1',
            #             #     'Priority': 'u=0, i',
            #             #     'Pragma': 'no-cache',
            #             #     'Cache-Control': 'no-cache'
            #             # },
            #             headers = {
            #                 'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
            #                 'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
            #                 'cache-control': 'no-cache',
            #                 'pragma': 'no-cache',
            #                 'priority': 'u=0, i',
            #                 'sec-ch-device-memory': '8',
            #                 'sec-ch-ua': '"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
            #                 'sec-ch-ua-arch': '"x86"',
            #                 'sec-ch-ua-full-version-list': '"Google Chrome";v="135.0.7049.95", "Not-A.Brand";v="8.0.0.0", "Chromium";v="135.0.7049.95"',
            #                 'sec-ch-ua-mobile': '?0',
            #                 'sec-ch-ua-model': '""',
            #                 'sec-ch-ua-platform': '"Linux"',
            #                 'sec-fetch-dest': 'document',
            #                 'sec-fetch-mode': 'navigate',
            #                 'sec-fetch-site': 'same-origin',
            #                 'sec-fetch-user': '?1',
            #                 'upgrade-insecure-requests': '1',
            #                 'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
            #                 'Cookie': save_datadome,
            #                 # 'cookie': '_sp_su=false; dnsDisplayed=undefined; signedLspa=undefined; utag_main__sn=1; _pcid=%7B%22browserId%22%3A%22mj6jq7pi4qdjvbky%22%7D; s_vnum=1797302409330%26vn%3D1; __pat=-18000000; xbc=%7Bkpcd%7DChBtajZqcTdwaTRxZGp2Ymt5EgpLS2JncXBCbHB1Gjx1NlhyNDlCMzhXV2RucFcwV3Y1TXloVDY2aEMxcmlEbG4xdldOQkJscmYwV3NLb1VOMThMRmFaWVFLMzIgAA; cX_P=mj6jq7pi4qdjvbky; djcs_route=2495a345-8bf0-45bf-a0ef-2baec5d71371; _meta_cross_domain_id=32c1bbc5-40e7-42a6-ac93-6581f1bc055a; TR=V2-8d154d8b19f78f442332dacd92b9f6e7d2dca15e654a5fbb12bd8f87ce5f801e; _ga=GA1.1.884062677.1765766415; LANG=en_US; cX_G=cx%3A111odm38gldqr1bjxg5gx4roi7%3A2yvih7utlhrvc; permutive-id=6e3ad5a8-54fa-4c6b-9762-0347245f35a2; s_fid=4A414F4A18B16A9F-2D05E666EAB1969E; ajs_anonymous_id=74651604-524e-4e74-8128-2b358bc89666; _meta_facebookTag_sync=1765767086984; _meta_googleAdsSegments_library_loaded=1765767086986; optimizelySession=0; ab_uuid=58e6e736-d627-4762-b0ee-6e0e3eab0583; _fbp=fb.1.1767864930571.337760041; _gcl_au=1.1.1044383468.1767864934; __tac=eyJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJodHRwczovL3d3dy5waWFuby5pbyIsImF1ZCI6IktLYmdxcEJscHUiLCJzdWIiOiJ7XCJ1XCI6XCI4ZDE1NGQ4YjE5Zjc4ZjQ0MjMzMmRhY2Q5MmI5ZjZlN2QyZGNhMTVlNjU0YTVmYmIxMmJkOGY4N2NlNWY4MDFlXCJ9IiwiZXhwIjoxNzcxMDYyMzkxLCJpYXQiOjE3Njg0NzAzOTF9.MtAbWw5EdMYvOB4dMhCPihpQ5EXm5bACR9VMpfGB1LU; __tae=1768787002611; _lr_geo_location=US; wsjregion=na%2Cus; _pctx=%7Bu%7DN4IgrgzgpgThIC5QA4AmBGArAFlcgRugJwBmA7MidtgEwDMdNqAhgMapE36kBsUZqJq2ZYoPHM0wl8hLnhLIyrKFOQAGdFESgADjCgkAlgA9EIAO4QAViAA0IAC4BPHVoQgAagA0QAX1-2kLAAyg7MDpBm%2BgDmhhAOsFCodiAQhgkAksnunDT06Mg86HTImDTYhURqan5AA; LANG_CHANGED=en_US; _fbp=fb.1.1767864930571.337760041; _lr_env_src_ats=false; _lr_sampling_rate=100; connect.sid=s%3ABmBGwMSZ5Hw1TY4gwDA8VhoQeWuToh4G.zV8dZaxGRAqj%2BNH4pMESk5qZSczf6NtdWCZNx0UPJl8; usr_prof_v2=eyJpYyI6NX0%3D; _lr_retry_request=true; pbjs-unifiedid_cst=CyzZLLwsaQ%3D%3D; ca_rt=T4UkRfgrPqCZ1xI1RGKD9w.pzumoHhZreeH8VjonnNMnYc4-FifGIUXcTRY0F3shD45Lv6MQ3uovKGP_kGA2mBS1H7AsdFNd8_jHOf56NPsSZSeY2StciJAKK-T9SIZb0A; ca_id=cad61591-29d6-4011-9f59-dfcfb57f3f0f.eJw1kN1Og0AQhd9lr4vtLvvbK1HQYGqrWDXRGLKwA6VSqmURifHdXarezXxn5mTmfKGy-oAmbfQO0Bytu31Togkq9K6qh3-6LLsBGodhp6vaAdtwhQmb-aflSE7y_c6pXVcZJ1LMQWWaeRiD71EA6WWYGS8DXyhBfVwQcNP2oPPX44I0mFEjM6wKIQtKie8To3OjSKYKDsIQk2vMgDOqWZFlmGRGFlLkwAo5w6PZYV9Di-bP6CKJoiS69OJlGD_E4X2wcOrj3ZUX3wThXxksw2QVh-k6OFtE6z94vTqLF9Fvg14mSHd2k9pq_B8LLgQjeMYnqD1eXNe3uRrSOEzuLt7x8NmX74oMwWrb4-3TY02TSJwfbNreNJfXsN08Odv8ANqCSbUdDX0uKeeETlD1C7iULlDuu4w_345AEUqPoGrdZ2hj7Vs7n077vj_p2-0Y-TSvK2gs-v4BlZWFPA.JS-vP35bqYfTckTo-Z50Ifl_-iQBLLBq5S2YcGXcOTXXEQ6IdNmN0iVqwBiSYqUGyYj4Kp2lQTXbHWQtSpa7R3GWpBSpLhfdxunUs163rsx4qWjPV0Fy6TYYJfLUW0W7gY5r5mA-mN5e5IFLmmSQmsieFWs0FOyP__DpJEfABO-M94KTZ2l1HWv77SGX4QtQjFBhEG1rH5J23gK5kU8Yyx7q-qBUE75K43XHJ1T3sV19aoqgMbwD_cU02giVtmrB31DDrQGniUuLSq1TUKHBouwSwBzhZXcVAGIcdt33Fh_v5lRAJcFitpmT5MQUjL4soshHHA2AIirepybHGGuHnA; DJSESSION=country%3Dvn%7C%7Ccontinent%3Das%7C%7Cregion%3D; gdprApplies=false; ccpaApplies=false; vcdpaApplies=false; regulationApplies=gdpr%3Afalse%2Ccpra%3Afalse%2Cvcdpa%3Afalse; _dj_ses.9183=*; AMCVS_CB68E4BA55144CAA0A4C98A5%40AdobeOrg=1; AMCV_CB68E4BA55144CAA0A4C98A5%40AdobeOrg=1585540135%7CMCMID%7C18347920969088586213741914578929941420%7CMCAAMLH-1769417335%7C3%7CMCAAMB-1769417335%7C6G1ynYcLPuiQxYZrsz_pkqfLG9yMXBpb2zX5dvJdYQJzPXImdj0y%7CMCOPTOUT-1768819735s%7CNONE%7CvVersion%7C4.4.0%7CMCIDTS%7C20466%7CMCAID%7CNONE; s_cc=true; djvideovol=1; s_sq=djglobal%252Cdjwsj%3D%2526c.%2526a.%2526activitymap.%2526page%253Dhttps%25253A%25252F%25252Fwww.wsj.com%25252F%2526link%253DPentagon%252520Places%2525201%25252C500%252520Soldiers%252520on%252520Alert%252520for%252520Possible%252520Minnesota%252520Deployment%2526region%253D__next%2526.activitymap%2526.a%2526.c; _pubcid_cst=DCwOLBEsaQ%3D%3D; _pubcid=94836c36-e0a4-42a0-a6de-747a359601e3; _pcus=eyJ1c2VyU2VnbWVudHMiOnsiQ09NUE9TRVIxWCI6eyJzZWdtZW50cyI6WyJhOXlqZWVuYWQ4MWkiLCJhOXlqZWVuYWQ4OXUiLCJhOXlrb2c0aXNlMXQiLCJhOXlscDEzbG1vZ2wiLCJhOXlscDEzbG1vaDAiLCJhYTlvc2tnb2pvYnkiLCJhYTlxNmU0czFuazgiLCJhYTlxNmU0czFua2IiLCJhYXZzcDBmcmxpdWYiLCJhYXZzcDBmcmxqYTEiLCJhYXZzcDBmcmxqZTUiLCJhYXZzcDBmcmxqbmsiLCJhYXZ3ZGdycW02d3EiLCJDU2NvcmU6Mzk5ODk5NGRiMDcyYWMwMzhlYmI2NWU2YjhjOWRkYWMyNWJkYjU5Mjpub19zY29yZSIsIkxUcmV0dXJuOmUwNGM5OGJmM2JmYzRjMTg2NjBjZDgzNzQ5NTEzZjlhMmExMDQwMjA6OSIsIkNTY29yZTpkZDM4ODU2ZTkzOTRmMjEzZjUxYWRkY2MxYWY5M2I0NzBlODQ3NzkzOm5vX3Njb3JlIiwiTFRzOjkxYjE4YTc2MDBmMmI5MjZiNjdiMmU2MDZiMGE3MDY3MWU5NGRiNzA6NyJdfX19; _meta_cross_domain_recheck=1768813736471; _scor_uid=49eaada5d9624e2e8548226e641145fe; _dj_sp_id=303e5b0c-50f8-4b86-abd5-97b2b47f86b1; utag_main=v_id:019b1fe15d3500114812a02668d005065001405d00bd0$_sn:31$_se:6$_ss:0$_st:1768816277465$vapi_domain:wsj.com$ses_id:1768812529908%3Bexp-session$_pn:6%3Bexp-session$_prevpage:WSJ_Home_US%20Home%20Page%3Bexp-1768818077633; ca_r=_; s_tp=9941; s_ppv=WSJ_Home_US%2520Home%2520Page%2C12%2C12%2C1207; _ncg_g_id_=1d790c5b-1ba4-4057-bd35-fdc3274eaa55.3.1767163054.1800350477; __gads=ID=753ed042d86fd218:T=1765766400:RT=1768814509:S=ALNI_Ma-uMUpI4_eFahl-Y9fOjjnqShSew; __gpi=UID=000012d5f71649fa:T=1765766400:RT=1768814509:S=ALNI_MbJC8TokSkV5NZcAqah5h0A8tEMtg; __eoi=ID=97027bfae593dd82:T=1765766400:RT=1768814509:S=AA-AfjZHgUdlSRDOIb9XuZWLDITy; __tbc=%7Bkpcd%7DChBtajZqcTdwaTRxZGp2Ymt5EgpLS2JncXBCbHB1Gjx1NlhyNDlCMzhXV2RucFcwV3Y1TXloVDY2aEMxcmlEbG4xdldOQkJscmYwV3NLb1VOMThMRmFaWVFLMzIgAA; _rdt_uuid=1768814478682.721db49d-8b79-4e77-a0b0-a1339f44685f; datadome=DaZMvEy7X81sJvWovJs5Vn6hbEt9~ohLevR9cl0_XV38Y1Awu8lXIK3OWFeLKBQ_LJ8dPvX2Pd8pCq5sE39CAA0E7HuU4bBeT0JrC3kJVpDx~txn8rbDSbVu4ApQUbB2; _uetsid=0e3c7df0f4d911f0b85f79c0e8654c9e; _uetvid=5a2f6080623311f0b69667aa1410dc75',
            #             },
            #             meta={
            #                 "proxy": self.my_proxy,
            #                 "source": source,
            #                 "save_datadome": save_datadome,
            #             },
            #             callback=self.parse_urls,
            #             dont_filter=False,
            #             errback=self.error_back_parse_urls,
            #         ) 
            for offset in reversed(range(0, 201, 100)):
                base_url = "https://services-delivery-api.intelsys.group/posts"
                params = {
                    "include": [
                        {
                            "relation": "owner",
                            "scope": {
                                "fields": ["type"]
                            }
                        }
                    ],
                    "offset": offset,
                    "limit": 100,
                    "order": ["created_time desc"],
                    "where": {
                        "or": [
                            {"owner_id": "aacf172142d9524b71c99c856b4dcfe7"},
                            {"author_id": "aacf172142d9524b71c99c856b4dcfe7"}
                        ]
                    }
                }

                query = {
                    "filter": json.dumps(params, separators=(',', ':')),
                    "apikey": "ZuVBeSGF52SQFJGjSAV8Usrs2eBqU27g"
                }

                url = f"{base_url}?{urlencode(query)}"
                yield scrapy.Request(
                    url = url,
                    meta={
                        "source": source,
                    },
                    callback=self.parse_urls_api,
                    dont_filter=True,
                    errback=self.error_back_start_request,
                )  
    def parse_urls_api(self, response: Response, **kwargs):
        source = response.meta["source"]
        if isinstance(source, bytes):
            source = json.loads(source.decode('utf-8')) 
        data = json.loads(response.text)    
        if data:
        # list_urls = ["https://www.wsj.com/world/asia/vietnam-is-building-islands-to-challenge-chinas-hold-on-a-vital-waterway-84198231"]
            save_datadome = self.get_datadome("https://www.barrons.com", '[]')
            cookie_save = f'{self.ca_id}; {save_datadome}'
            headers = {
                'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
                'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
                'cache-control': 'no-cache',
                'pragma': 'no-cache',
                'priority': 'u=0, i',
                # 'referer': 'https://www.wsj.com/',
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
                'Cookie': cookie_save,
                'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
                # 'cookie': '_sp_su=false; dnsDisplayed=undefined; signedLspa=undefined; utag_main__sn=1; _pcid=%7B%22browserId%22%3A%22mj6jq7pi4qdjvbky%22%7D; s_vnum=1797302409330%26vn%3D1; __pat=-18000000; xbc=%7Bkpcd%7DChBtajZqcTdwaTRxZGp2Ymt5EgpLS2JncXBCbHB1Gjx1NlhyNDlCMzhXV2RucFcwV3Y1TXloVDY2aEMxcmlEbG4xdldOQkJscmYwV3NLb1VOMThMRmFaWVFLMzIgAA; cX_P=mj6jq7pi4qdjvbky; djcs_route=2495a345-8bf0-45bf-a0ef-2baec5d71371; _meta_cross_domain_id=32c1bbc5-40e7-42a6-ac93-6581f1bc055a; TR=V2-8d154d8b19f78f442332dacd92b9f6e7d2dca15e654a5fbb12bd8f87ce5f801e; _ga=GA1.1.884062677.1765766415; LANG=en_US; cX_G=cx%3A111odm38gldqr1bjxg5gx4roi7%3A2yvih7utlhrvc; permutive-id=6e3ad5a8-54fa-4c6b-9762-0347245f35a2; s_fid=4A414F4A18B16A9F-2D05E666EAB1969E; ajs_anonymous_id=74651604-524e-4e74-8128-2b358bc89666; _meta_facebookTag_sync=1765767086984; _meta_googleAdsSegments_library_loaded=1765767086986; optimizelySession=0; ab_uuid=58e6e736-d627-4762-b0ee-6e0e3eab0583; _fbp=fb.1.1767864930571.337760041; _gcl_au=1.1.1044383468.1767864934; __tac=eyJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJodHRwczovL3d3dy5waWFuby5pbyIsImF1ZCI6IktLYmdxcEJscHUiLCJzdWIiOiJ7XCJ1XCI6XCI4ZDE1NGQ4YjE5Zjc4ZjQ0MjMzMmRhY2Q5MmI5ZjZlN2QyZGNhMTVlNjU0YTVmYmIxMmJkOGY4N2NlNWY4MDFlXCJ9IiwiZXhwIjoxNzcxMDYyMzkxLCJpYXQiOjE3Njg0NzAzOTF9.MtAbWw5EdMYvOB4dMhCPihpQ5EXm5bACR9VMpfGB1LU; __tae=1768787002611; _lr_geo_location=US; wsjregion=na%2Cus; _pctx=%7Bu%7DN4IgrgzgpgThIC5QA4AmBGArAFlcgRugJwBmA7MidtgEwDMdNqAhgMapE36kBsUZqJq2ZYoPHM0wl8hLnhLIyrKFOQAGdFESgADjCgkAlgA9EIAO4QAViAA0IAC4BPHVoQgAagA0QAX1-2kLAAyg7MDpBm%2BgDmhhAOsFCodiAQhgkAksnunDT06Mg86HTImDTYhURqan5AA; LANG_CHANGED=en_US; _fbp=fb.1.1767864930571.337760041; _lr_env_src_ats=false; _lr_sampling_rate=100; connect.sid=s%3ABmBGwMSZ5Hw1TY4gwDA8VhoQeWuToh4G.zV8dZaxGRAqj%2BNH4pMESk5qZSczf6NtdWCZNx0UPJl8; usr_prof_v2=eyJpYyI6NX0%3D; _lr_retry_request=true; pbjs-unifiedid_cst=CyzZLLwsaQ%3D%3D; ca_rt=T4UkRfgrPqCZ1xI1RGKD9w.pzumoHhZreeH8VjonnNMnYc4-FifGIUXcTRY0F3shD45Lv6MQ3uovKGP_kGA2mBS1H7AsdFNd8_jHOf56NPsSZSeY2StciJAKK-T9SIZb0A; ca_id=cad61591-29d6-4011-9f59-dfcfb57f3f0f.eJw1kN1Og0AQhd9lr4vtLvvbK1HQYGqrWDXRGLKwA6VSqmURifHdXarezXxn5mTmfKGy-oAmbfQO0Bytu31Togkq9K6qh3-6LLsBGodhp6vaAdtwhQmb-aflSE7y_c6pXVcZJ1LMQWWaeRiD71EA6WWYGS8DXyhBfVwQcNP2oPPX44I0mFEjM6wKIQtKie8To3OjSKYKDsIQk2vMgDOqWZFlmGRGFlLkwAo5w6PZYV9Di-bP6CKJoiS69OJlGD_E4X2wcOrj3ZUX3wThXxksw2QVh-k6OFtE6z94vTqLF9Fvg14mSHd2k9pq_B8LLgQjeMYnqD1eXNe3uRrSOEzuLt7x8NmX74oMwWrb4-3TY02TSJwfbNreNJfXsN08Odv8ANqCSbUdDX0uKeeETlD1C7iULlDuu4w_345AEUqPoGrdZ2hj7Vs7n077vj_p2-0Y-TSvK2gs-v4BlZWFPA.JS-vP35bqYfTckTo-Z50Ifl_-iQBLLBq5S2YcGXcOTXXEQ6IdNmN0iVqwBiSYqUGyYj4Kp2lQTXbHWQtSpa7R3GWpBSpLhfdxunUs163rsx4qWjPV0Fy6TYYJfLUW0W7gY5r5mA-mN5e5IFLmmSQmsieFWs0FOyP__DpJEfABO-M94KTZ2l1HWv77SGX4QtQjFBhEG1rH5J23gK5kU8Yyx7q-qBUE75K43XHJ1T3sV19aoqgMbwD_cU02giVtmrB31DDrQGniUuLSq1TUKHBouwSwBzhZXcVAGIcdt33Fh_v5lRAJcFitpmT5MQUjL4soshHHA2AIirepybHGGuHnA; DJSESSION=country%3Dvn%7C%7Ccontinent%3Das%7C%7Cregion%3D; gdprApplies=false; ccpaApplies=false; vcdpaApplies=false; regulationApplies=gdpr%3Afalse%2Ccpra%3Afalse%2Cvcdpa%3Afalse; _dj_ses.9183=*; AMCVS_CB68E4BA55144CAA0A4C98A5%40AdobeOrg=1; AMCV_CB68E4BA55144CAA0A4C98A5%40AdobeOrg=1585540135%7CMCMID%7C18347920969088586213741914578929941420%7CMCAAMLH-1769417335%7C3%7CMCAAMB-1769417335%7C6G1ynYcLPuiQxYZrsz_pkqfLG9yMXBpb2zX5dvJdYQJzPXImdj0y%7CMCOPTOUT-1768819735s%7CNONE%7CvVersion%7C4.4.0%7CMCIDTS%7C20466%7CMCAID%7CNONE; s_cc=true; djvideovol=1; s_sq=djglobal%252Cdjwsj%3D%2526c.%2526a.%2526activitymap.%2526page%253Dhttps%25253A%25252F%25252Fwww.wsj.com%25252F%2526link%253DPentagon%252520Places%2525201%25252C500%252520Soldiers%252520on%252520Alert%252520for%252520Possible%252520Minnesota%252520Deployment%2526region%253D__next%2526.activitymap%2526.a%2526.c; _pubcid_cst=DCwOLBEsaQ%3D%3D; _pubcid=94836c36-e0a4-42a0-a6de-747a359601e3; _meta_cross_domain_recheck=1768813736471; _scor_uid=49eaada5d9624e2e8548226e641145fe; _dj_sp_id=303e5b0c-50f8-4b86-abd5-97b2b47f86b1; ca_r=_; __gads=ID=753ed042d86fd218:T=1765766400:RT=1768814509:S=ALNI_Ma-uMUpI4_eFahl-Y9fOjjnqShSew; __gpi=UID=000012d5f71649fa:T=1765766400:RT=1768814509:S=ALNI_MbJC8TokSkV5NZcAqah5h0A8tEMtg; __eoi=ID=97027bfae593dd82:T=1765766400:RT=1768814509:S=AA-AfjZHgUdlSRDOIb9XuZWLDITy; utag_main=v_id:019b1fe15d3500114812a02668d005065001405d00bd0$_sn:31$_se:7$_ss:0$_st:1768816286829$vapi_domain:wsj.com$ses_id:1768812529908%3Bexp-session$_pn:7%3Bexp-session$_prevpage:WSJ_Home_US%20Home%20Page%3Bexp-1768818087041; _ncg_g_id_=1d790c5b-1ba4-4057-bd35-fdc3274eaa55.3.1767163054.1800350486; __tbc=%7Bkpcd%7DChBtajZqcTdwaTRxZGp2Ymt5EgpLS2JncXBCbHB1Gjx1NlhyNDlCMzhXV2RucFcwV3Y1TXloVDY2aEMxcmlEbG4xdldOQkJscmYwV3NLb1VOMThMRmFaWVFLMzIgAA; _pcus=eyJ1c2VyU2VnbWVudHMiOnsiQ09NUE9TRVIxWCI6eyJzZWdtZW50cyI6WyJhOXlqZWVuYWQ4MWkiLCJhOXlqZWVuYWQ4OXUiLCJhOXlrb2c0aXNlMXQiLCJhOXlscDEzbG1vZ2wiLCJhOXlscDEzbG1vaDAiLCJhYTlvc2tnb2pvYnkiLCJhYTlxNmU0czFuazgiLCJhYTlxNmU0czFua2IiLCJhYXZzcDBmcmxpdWYiLCJhYXZzcDBmcmxqYTEiLCJhYXZzcDBmcmxqZTUiLCJhYXZzcDBmcmxqbmsiLCJhYXZ3ZGdycW02d3EiLCJDU2NvcmU6Mzk5ODk5NGRiMDcyYWMwMzhlYmI2NWU2YjhjOWRkYWMyNWJkYjU5Mjpub19zY29yZSIsIkxUcmV0dXJuOmUwNGM5OGJmM2JmYzRjMTg2NjBjZDgzNzQ5NTEzZjlhMmExMDQwMjA6OSIsIkNTY29yZTpkZDM4ODU2ZTkzOTRmMjEzZjUxYWRkY2MxYWY5M2I0NzBlODQ3NzkzOm5vX3Njb3JlIiwiTFRzOjkxYjE4YTc2MDBmMmI5MjZiNjdiMmU2MDZiMGE3MDY3MWU5NGRiNzA6OCJdfX19; _uetsid=0e3c7df0f4d911f0b85f79c0e8654c9e; _uetvid=5a2f6080623311f0b69667aa1410dc75; datadome=xkf70NpjuNTa2~_c38EWjsic1sY3bbWsEPiPPwGZdPk0Knk76DRodXdI4XT6Cte0nMHhyyPQZ7EM6mXqzDG9hrl3gDkYgrZ4pksLLgENM~9yXt8Y8PncJPTT6h7vEuwZ; s_tp=10056; s_ppv=%5B%5BB%5D%5D',
            }
            for temp in data:
                yield scrapy.Request(
                    url=temp.get('url'),
                    headers=headers,
                    meta={
                        "proxy": self.my_proxy,
                        'url': temp.get('url'),
                        "source": source,
                        "cookie_save": cookie_save
                    },
                    callback=self.parse_news,
                    dont_filter=False,
                    errback=self.error_back_start_request,
                )      
    def error_back_parse_urls(self, failure):
        request = failure.request
        url = request.url
        source = request.meta.get("source")
        retry_times = request.meta.get("retry_times", 0)

        # self.logger.warning(f"[PARSE_ERR] {failure.value} | {url}")

        if retry_times >= 3:
            self.logger.error(f"[DROP] {url} after 3 retries")
            return

        try:
            save_datadome = self.get_datadome(url, '[]')
            self.logger.info(f"[Datadome] refreshed for {url}")
        except Exception as e:
            self.logger.error(f"[Datadome refresh failed] {e}")
            return
        yield scrapy.Request(
            url = url,
            headers={
                'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
                'Accept-Encoding': 'gzip, deflate, br, zstd',
                # 'Connection': 'keep-alive',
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
                "save_datadome": save_datadome,
            },
            callback=self.parse_urls,
            dont_filter=True,
            errback=self.error_back_parse_urls,
        )    
           
    def extract_urls(self, obj, key="sourceUrl"):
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
        
    def load_proxy_pool(self):
        if not os.path.exists("wsj_news/proxy_pool.json"):
            return "", ""
        try:
            with open("wsj_news/proxy_pool.json", "r", encoding="utf-8") as f:
                text = f.read().strip()
                if not text:     # file rỗng
                    return "", ""
                data = json.loads(text)
                return data["proxies"], data["index"]
        except:
            return "", ""         # file hỏng

    
    def save_proxy_index(self, token, spider_id, filename):
        
        url = f"http://127.0.0.1:8080/api/spiders/{spider_id}/files/save"
        payload_data = {
            "proxies": self.proxy_list,
            "index": self.proxy_index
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
            new_data = self.get_datadome('https://www.barrons.com', '[]')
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

             
    # def get_datadome(self, url_ref, eventCounters):
    #     headers = {
    #         'accept': '*/*',
    #         'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
    #         'cache-control': 'no-cache',
    #         'content-type': 'application/x-www-form-urlencoded',
    #         'origin': f'https://{urlparse(url_ref).netloc}',
    #         'pragma': 'no-cache',
    #         'priority': 'u=1, i',
    #         'referer': f'https://{urlparse(url_ref).netloc}/',
    #         'sec-ch-ua': '"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
    #         'sec-ch-ua-mobile': '?0',
    #         'sec-ch-ua-platform': '"Linux"',
    #         'sec-fetch-dest': 'empty',
    #         'sec-fetch-mode': 'cors',
    #         'sec-fetch-site': 'cross-site',
    #         'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
    #     }
    #     parsed = urlparse(url_ref)
    #     path_and_query = parsed.path + "?" + parsed.query
    #     raw = secrets.token_bytes(4096)  # đủ lớn
    #     token = base64.urlsafe_b64encode(raw).decode('ascii')
    #     token = token.replace('=', '')[:5484]
    #     data = {
    #         'jspl': token,
    #         'eventCounters': eventCounters,
    #         'jsType': 'ch', #ch
    #         'cid': base64.urlsafe_b64encode(secrets.token_bytes(96)).decode()[:128], #datadome.replace("datadome=", ""),
    #         'ddk': 'D428D51E28968797BC27FB9153435D',
    #         'Referer': quote(url_ref, safe=""),
    #         'request': quote(path_and_query, safe=""),
    #         'responsePage': 'origin',
    #         'ddv': '5.1.14',
    #     }
    #     proxies = {
    #         'http': self.my_proxy,
    #         'https': self.my_proxy
    #     }
    #     try:
    #         response = requests.request("POST", 'https://api-js.datadome.co/js/', headers=headers, data=data, proxies = proxies)
    #         data_output = json.loads(response.text)
    #         cookie_data = safe_extract(data_output, 'cookie')
    #         if cookie_data:
    #             new_datadome = cookie_data.split(';')[0]
    #             if new_datadome:
    #                 # self.write_file(self.write_token, "687e15ae2afe3ceceb4baf20", CACHE_FILE, new_datadome)
    #                 return new_datadome
    #             else:
    #                 return self.get_datadome_cached()
    #         return ""
    #     except json.JSONDecodeError:
    #         print("[DEBUG] Datadome không trả JSON:")
    #         return ""

        

    def get_datadome(self, url_ref, eventCounters, max_retries=5):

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
        path_and_query = parsed.path + ("?" + parsed.query if parsed.query else "")

        proxies = {
            'http': self.my_proxy,
            'https': self.my_proxy
        }

        for attempt in range(1, max_retries + 1):
            try:
                raw = secrets.token_bytes(4096)
                number = random.randint(5300, 5500)
                token = base64.urlsafe_b64encode(raw).decode('ascii').replace('=', '')[:number]

                data = {
                    'jspl': token,
                    'eventCounters': eventCounters,
                    'jsType': 'ch',
                    'cid': base64.urlsafe_b64encode(secrets.token_bytes(96)).decode()[:128],
                    'ddk': 'D428D51E28968797BC27FB9153435D',
                    'Referer': quote(url_ref, safe=""),
                    'request': quote(path_and_query, safe=""),
                    'responsePage': 'origin',
                    'ddv': '5.6.2',
                }

                response = requests.post(
                    'https://api-js.datadome.co/js/',
                    headers=headers,
                    data=data,
                    proxies=proxies,
                    timeout=15
                )

                if response.status_code in (502, 503):
                    raise ConnectionError(f"HTTP {response.status_code}")

                data_output = response.json()
                cookie_data = safe_extract(data_output, 'cookie')

                if not cookie_data:
                    raise ValueError("Datadome JSON không có cookie")

                new_datadome = cookie_data.split(';')[0]
                if not new_datadome:
                    raise ValueError("Cookie datadome rỗng")

                return new_datadome

            except (ProxyError, Timeout, ConnectionError, ValueError, json.JSONDecodeError) as e:
                print(f"[Datadome Retry {attempt}/{max_retries}] {e}")

                if attempt == max_retries:
                    print("[Datadome FAIL] fallback cache")
                    return self.get_datadome_cached()

                time.sleep(2 * attempt)
                        
    def parse_urls(self, response: Response, **kwargs):
        save_datadome= response.meta["save_datadome"]
        source = response.meta["source"]
        # datadome = response.meta["datadome"]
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
                    if not self.check_link(url) and ("/livecoverage/" not in url) and ('www.barrons.com' in url):
                        # save_datadome = self.get_datadome(url, '[]')
                        cookie_save = f'{self.ca_id}; {save_datadome}'
                        yield scrapy.Request(
                            url=url,
                            # headers= {
                            #     'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
                            #     'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                            #     'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
                            #     'Accept-Encoding': 'gzip, deflate, br, zstd',
                            #     # 'Connection': 'keep-alive',
                            #     # 'Referer': 'https://www.wsj.com/news/latest-headlines',
                            #     'Cookie': cookie_save,
                            #     'Upgrade-Insecure-Requests': '1',
                            #     'Sec-Fetch-Dest': 'document',
                            #     'Sec-Fetch-Mode': 'navigate',
                            #     'Sec-Fetch-Site': 'same-origin',
                            #     'Sec-Fetch-User': '?1',
                            #     'Priority': 'u=0, i',
                            #     'Pragma': 'no-cache',
                            #     'Cache-Control': 'no-cache'
                            # },
                            headers = {
                                'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
                                'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
                                'cache-control': 'no-cache',
                                'pragma': 'no-cache',
                                'priority': 'u=0, i',
                                # 'referer': 'https://www.wsj.com/',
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
                                'Cookie': cookie_save,
                                'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
                                # 'cookie': '_sp_su=false; dnsDisplayed=undefined; signedLspa=undefined; utag_main__sn=1; _pcid=%7B%22browserId%22%3A%22mj6jq7pi4qdjvbky%22%7D; s_vnum=1797302409330%26vn%3D1; __pat=-18000000; xbc=%7Bkpcd%7DChBtajZqcTdwaTRxZGp2Ymt5EgpLS2JncXBCbHB1Gjx1NlhyNDlCMzhXV2RucFcwV3Y1TXloVDY2aEMxcmlEbG4xdldOQkJscmYwV3NLb1VOMThMRmFaWVFLMzIgAA; cX_P=mj6jq7pi4qdjvbky; djcs_route=2495a345-8bf0-45bf-a0ef-2baec5d71371; _meta_cross_domain_id=32c1bbc5-40e7-42a6-ac93-6581f1bc055a; TR=V2-8d154d8b19f78f442332dacd92b9f6e7d2dca15e654a5fbb12bd8f87ce5f801e; _ga=GA1.1.884062677.1765766415; LANG=en_US; cX_G=cx%3A111odm38gldqr1bjxg5gx4roi7%3A2yvih7utlhrvc; permutive-id=6e3ad5a8-54fa-4c6b-9762-0347245f35a2; s_fid=4A414F4A18B16A9F-2D05E666EAB1969E; ajs_anonymous_id=74651604-524e-4e74-8128-2b358bc89666; _meta_facebookTag_sync=1765767086984; _meta_googleAdsSegments_library_loaded=1765767086986; optimizelySession=0; ab_uuid=58e6e736-d627-4762-b0ee-6e0e3eab0583; _fbp=fb.1.1767864930571.337760041; _gcl_au=1.1.1044383468.1767864934; __tac=eyJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJodHRwczovL3d3dy5waWFuby5pbyIsImF1ZCI6IktLYmdxcEJscHUiLCJzdWIiOiJ7XCJ1XCI6XCI4ZDE1NGQ4YjE5Zjc4ZjQ0MjMzMmRhY2Q5MmI5ZjZlN2QyZGNhMTVlNjU0YTVmYmIxMmJkOGY4N2NlNWY4MDFlXCJ9IiwiZXhwIjoxNzcxMDYyMzkxLCJpYXQiOjE3Njg0NzAzOTF9.MtAbWw5EdMYvOB4dMhCPihpQ5EXm5bACR9VMpfGB1LU; __tae=1768787002611; _lr_geo_location=US; wsjregion=na%2Cus; _pctx=%7Bu%7DN4IgrgzgpgThIC5QA4AmBGArAFlcgRugJwBmA7MidtgEwDMdNqAhgMapE36kBsUZqJq2ZYoPHM0wl8hLnhLIyrKFOQAGdFESgADjCgkAlgA9EIAO4QAViAA0IAC4BPHVoQgAagA0QAX1-2kLAAyg7MDpBm%2BgDmhhAOsFCodiAQhgkAksnunDT06Mg86HTImDTYhURqan5AA; LANG_CHANGED=en_US; _fbp=fb.1.1767864930571.337760041; _lr_env_src_ats=false; _lr_sampling_rate=100; connect.sid=s%3ABmBGwMSZ5Hw1TY4gwDA8VhoQeWuToh4G.zV8dZaxGRAqj%2BNH4pMESk5qZSczf6NtdWCZNx0UPJl8; usr_prof_v2=eyJpYyI6NX0%3D; _lr_retry_request=true; pbjs-unifiedid_cst=CyzZLLwsaQ%3D%3D; ca_rt=T4UkRfgrPqCZ1xI1RGKD9w.pzumoHhZreeH8VjonnNMnYc4-FifGIUXcTRY0F3shD45Lv6MQ3uovKGP_kGA2mBS1H7AsdFNd8_jHOf56NPsSZSeY2StciJAKK-T9SIZb0A; ca_id=cad61591-29d6-4011-9f59-dfcfb57f3f0f.eJw1kN1Og0AQhd9lr4vtLvvbK1HQYGqrWDXRGLKwA6VSqmURifHdXarezXxn5mTmfKGy-oAmbfQO0Bytu31Togkq9K6qh3-6LLsBGodhp6vaAdtwhQmb-aflSE7y_c6pXVcZJ1LMQWWaeRiD71EA6WWYGS8DXyhBfVwQcNP2oPPX44I0mFEjM6wKIQtKie8To3OjSKYKDsIQk2vMgDOqWZFlmGRGFlLkwAo5w6PZYV9Di-bP6CKJoiS69OJlGD_E4X2wcOrj3ZUX3wThXxksw2QVh-k6OFtE6z94vTqLF9Fvg14mSHd2k9pq_B8LLgQjeMYnqD1eXNe3uRrSOEzuLt7x8NmX74oMwWrb4-3TY02TSJwfbNreNJfXsN08Odv8ANqCSbUdDX0uKeeETlD1C7iULlDuu4w_345AEUqPoGrdZ2hj7Vs7n077vj_p2-0Y-TSvK2gs-v4BlZWFPA.JS-vP35bqYfTckTo-Z50Ifl_-iQBLLBq5S2YcGXcOTXXEQ6IdNmN0iVqwBiSYqUGyYj4Kp2lQTXbHWQtSpa7R3GWpBSpLhfdxunUs163rsx4qWjPV0Fy6TYYJfLUW0W7gY5r5mA-mN5e5IFLmmSQmsieFWs0FOyP__DpJEfABO-M94KTZ2l1HWv77SGX4QtQjFBhEG1rH5J23gK5kU8Yyx7q-qBUE75K43XHJ1T3sV19aoqgMbwD_cU02giVtmrB31DDrQGniUuLSq1TUKHBouwSwBzhZXcVAGIcdt33Fh_v5lRAJcFitpmT5MQUjL4soshHHA2AIirepybHGGuHnA; DJSESSION=country%3Dvn%7C%7Ccontinent%3Das%7C%7Cregion%3D; gdprApplies=false; ccpaApplies=false; vcdpaApplies=false; regulationApplies=gdpr%3Afalse%2Ccpra%3Afalse%2Cvcdpa%3Afalse; _dj_ses.9183=*; AMCVS_CB68E4BA55144CAA0A4C98A5%40AdobeOrg=1; AMCV_CB68E4BA55144CAA0A4C98A5%40AdobeOrg=1585540135%7CMCMID%7C18347920969088586213741914578929941420%7CMCAAMLH-1769417335%7C3%7CMCAAMB-1769417335%7C6G1ynYcLPuiQxYZrsz_pkqfLG9yMXBpb2zX5dvJdYQJzPXImdj0y%7CMCOPTOUT-1768819735s%7CNONE%7CvVersion%7C4.4.0%7CMCIDTS%7C20466%7CMCAID%7CNONE; s_cc=true; djvideovol=1; s_sq=djglobal%252Cdjwsj%3D%2526c.%2526a.%2526activitymap.%2526page%253Dhttps%25253A%25252F%25252Fwww.wsj.com%25252F%2526link%253DPentagon%252520Places%2525201%25252C500%252520Soldiers%252520on%252520Alert%252520for%252520Possible%252520Minnesota%252520Deployment%2526region%253D__next%2526.activitymap%2526.a%2526.c; _pubcid_cst=DCwOLBEsaQ%3D%3D; _pubcid=94836c36-e0a4-42a0-a6de-747a359601e3; _meta_cross_domain_recheck=1768813736471; _scor_uid=49eaada5d9624e2e8548226e641145fe; _dj_sp_id=303e5b0c-50f8-4b86-abd5-97b2b47f86b1; ca_r=_; __gads=ID=753ed042d86fd218:T=1765766400:RT=1768814509:S=ALNI_Ma-uMUpI4_eFahl-Y9fOjjnqShSew; __gpi=UID=000012d5f71649fa:T=1765766400:RT=1768814509:S=ALNI_MbJC8TokSkV5NZcAqah5h0A8tEMtg; __eoi=ID=97027bfae593dd82:T=1765766400:RT=1768814509:S=AA-AfjZHgUdlSRDOIb9XuZWLDITy; utag_main=v_id:019b1fe15d3500114812a02668d005065001405d00bd0$_sn:31$_se:7$_ss:0$_st:1768816286829$vapi_domain:wsj.com$ses_id:1768812529908%3Bexp-session$_pn:7%3Bexp-session$_prevpage:WSJ_Home_US%20Home%20Page%3Bexp-1768818087041; _ncg_g_id_=1d790c5b-1ba4-4057-bd35-fdc3274eaa55.3.1767163054.1800350486; __tbc=%7Bkpcd%7DChBtajZqcTdwaTRxZGp2Ymt5EgpLS2JncXBCbHB1Gjx1NlhyNDlCMzhXV2RucFcwV3Y1TXloVDY2aEMxcmlEbG4xdldOQkJscmYwV3NLb1VOMThMRmFaWVFLMzIgAA; _pcus=eyJ1c2VyU2VnbWVudHMiOnsiQ09NUE9TRVIxWCI6eyJzZWdtZW50cyI6WyJhOXlqZWVuYWQ4MWkiLCJhOXlqZWVuYWQ4OXUiLCJhOXlrb2c0aXNlMXQiLCJhOXlscDEzbG1vZ2wiLCJhOXlscDEzbG1vaDAiLCJhYTlvc2tnb2pvYnkiLCJhYTlxNmU0czFuazgiLCJhYTlxNmU0czFua2IiLCJhYXZzcDBmcmxpdWYiLCJhYXZzcDBmcmxqYTEiLCJhYXZzcDBmcmxqZTUiLCJhYXZzcDBmcmxqbmsiLCJhYXZ3ZGdycW02d3EiLCJDU2NvcmU6Mzk5ODk5NGRiMDcyYWMwMzhlYmI2NWU2YjhjOWRkYWMyNWJkYjU5Mjpub19zY29yZSIsIkxUcmV0dXJuOmUwNGM5OGJmM2JmYzRjMTg2NjBjZDgzNzQ5NTEzZjlhMmExMDQwMjA6OSIsIkNTY29yZTpkZDM4ODU2ZTkzOTRmMjEzZjUxYWRkY2MxYWY5M2I0NzBlODQ3NzkzOm5vX3Njb3JlIiwiTFRzOjkxYjE4YTc2MDBmMmI5MjZiNjdiMmU2MDZiMGE3MDY3MWU5NGRiNzA6OCJdfX19; _uetsid=0e3c7df0f4d911f0b85f79c0e8654c9e; _uetvid=5a2f6080623311f0b69667aa1410dc75; datadome=xkf70NpjuNTa2~_c38EWjsic1sY3bbWsEPiPPwGZdPk0Knk76DRodXdI4XT6Cte0nMHhyyPQZ7EM6mXqzDG9hrl3gDkYgrZ4pksLLgENM~9yXt8Y8PncJPTT6h7vEuwZ; s_tp=10056; s_ppv=%5B%5BB%5D%5D',
                            },
                            meta={
                                "proxy": self.my_proxy,
                                'url': url,
                                "source": source,
                                "cookie_save": cookie_save,
                            },
                            callback=self.parse_news,
                            dont_filter=False,
                            errback=self.error_back_parse_news,
                        )
            else:
                self.logger.info(
                    f"[{self.name}] INFO [CRAWLER-MONITOR] [FINISH] Can not parse urls"
                )
    def error_back_parse_news(self, failure):
        request = failure.request
        url = request.url
        source = request.meta.get("source")
        retry_times = request.meta.get("retry_times", 0)

        # self.logger.warning(f"[PARSE_ERR] {failure.value} | {url}")

        if retry_times >= 3:
            self.logger.error(f"[DROP] {url} after 3 retries")
            return

        try:
            save_datadome = self.get_datadome(url, '[]')
            self.logger.info(f"[Datadome] refreshed for {url}")
        except Exception as e:
            self.logger.error(f"[Datadome refresh failed] {e}")
            return
        cookie_save = f"{self.ca_id}; {save_datadome}"

        yield scrapy.Request(
            url=url,
            headers={
                'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0',
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                'Accept-Language': 'vi,en-US;q=0.7,en;q=0.3',
                'Accept-Encoding': 'gzip, deflate, br, zstd',
                # 'Connection': 'keep-alive',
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
                "url": url,
                "source": source,
                "retry_times": retry_times + 1,
                "cookie_save": cookie_save
            },
            callback=self.parse_news,
            errback=self.error_back_parse_news,
            dont_filter=True
        )

    def get_document_key(self, url, encryptedDocumentKey, proxies_input, cookie_save):
    
        proxies = {"http": proxies_input, "https": proxies_input}
        match = re.search(r'https://www\.barrons\.com(/[^?]+(?:\?[^ ]*)?)', url)
        if match:
            x_original_url = match.group(1)
            response = requests.get(
                url='https://www.barrons.com/client',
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
                    'x-original-host': 'www.barrons.com',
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
    
    def get_url_slug(self, url: str) -> str:
        try:
            path = urlparse(url).path
            slug = PurePosixPath(path).name
            return slug or ""
        except Exception:
            return "" 
        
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
                author = "barrons"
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
                'entry_rowkey': self.generateKey(url),
                'crawler_system': 'api-crawler',
                'post_author': author,
                'author_name': source['name'],
                'owner_type': 'news',
                'author_id':source['profile_id'],
            }

            if (section is None or section.lower() != "barrons pro"): 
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
                url_slug = self.get_url_slug(url)

                images = response.css(f'''
                    section figure picture img::attr(src),
                    div.ai2html_export img::attr(src),
                    article[id="{url_slug}"] figure img::attr(src),
                    span[data-testid="article-hero"] figure img::attr(src)
                ''').getall()
                
                figcaption_texts = response.css(
                    f'''
                    article[id="{url_slug}"] figcaption *::text,
                    span[data-testid="article-hero"] figcaption *::text
                    '''
                ).getall()

                figcaption_texts = [c.strip() for c in figcaption_texts if c.strip()]
                figcaption_joined = " ".join(figcaption_texts) if figcaption_texts else ""

                other_captions = response.css(
                    '''
                    figcaption span.e1m33gv80::text,
                    div.djai2html-foot p::text,
                    div.djai2html-foot tspan::text
                    '''
                ).getall()

                other_captions = [c.strip() for c in other_captions if c.strip()]

                # 3️⃣ caption_images cuối cùng
                caption_images = []
                if figcaption_joined:
                    caption_images.append(figcaption_joined)

                caption_images.extend(other_captions)
                attachments = []
                # for image, caption in zip(images,caption_images):
                for image, caption in zip_longest(images, caption_images, fillvalue=""):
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
                        "entry_rowkey": self.generateKey(url),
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
                
            elif (section.lower() == "barrons pro"):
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
                                        "entry_rowkey": self.generateKey(url),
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
            set_name = f"{self.redis_cache}:barrons"
            status = self.redis_conn.hget(set_name, key)
            if status:
                return status
        except Exception:
            pass
        return False

    def generateKey(self, uniqueString):
        md5HexString = hashlib.md5(str(uniqueString).encode("utf-8")).hexdigest()
        return str(int(md5HexString, 16))[:27]
