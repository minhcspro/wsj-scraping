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
import secrets
import base64, urllib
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
    name = "test_garena"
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
        # self.get_source()
        # if self.check_lag:
        #     self.get_lag_kafka()
        # self.logger.info(
        #     f"[CRAWLER-MONITOR] [{self.name}] [ITEM] [Topic:{self.topic}] Total source: {len(self.queue)}"
        # )
        self.my_proxy = self.proxy_4g
        accounts = [
            "thanhpro1",
            "thanhpro2",
            "thanhpro3",
            "dragonking01",
            "dragonking02",
            "firehunter99",
            "darkvip777",
            "shadowkill12",
            "minhpro2024",
            "hieuvip888",
            "garena001",
            "garena002",
            "garena003",
            "proplayer100",
            "proplayer101",
            "proplayer102",
            "killer001",
            "killer002",
            "killer003",
            "hunter001",
            "garenagod1",
            "garenagod2",
            "dragonfire1",
            "dragonfire2",
            "dragonfire3",
            "shadowpro1",
            "shadowpro2",
            "shadowpro3",
            "vietgamer01",
            "vietgamer02",
            "vietgamer03",
            "thanhkiller1",
            "thanhkiller2",
            "thanhkiller3",
            "darkdragon11",
            "darkdragon12",
            "darkdragon13",
            "vipmaster01",
            "vipmaster02",
            "vipmaster03",
            "freefire001",
            "freefire002",
            "freefire003",
            "rankhero01",
            "rankhero02",
            "rankhero03",
            "elitepro01",
            "elitepro02",
            "elitepro03",
            "ghostkill01",
            "ghostkill02",
            "ghostkill03",
            "phoenix001",
            "phoenix002",
            "phoenix003",
            "legendpro01",
            "legendpro02",
            "legendpro03",
            "warrior001",
            "warrior002",
            "warrior003",
            "godmode001",
            "godmode002",
            "godmode003",
            "thunder001",
            "thunder002",
            "thunder003",
            "nightwolf01",
            "nightwolf02",
            "nightwolf03",
            "toxicpro01",
            "toxicpro02",
            "toxicpro03",
            "sniper001",
            "sniper002",
            "sniper003",
            "demongod01",
            "demongod02",
            "demongod03",
            "akmaster01",
            "akmaster02",
            "akmaster03",
            "rushking01",
            "rushking02",
            "rushking03",
            "campfire01",
            "campfire02",
            "campfire03",
            "topglobal01",
            "topglobal02",
            "topglobal03",
            "headshot01",
            "headshot02",
            "headshot03",
            "garenavip01",
            "garenavip02",
            "garenavip03",
            "mythic001",
            "mythic002",
            "mythic003"
            ]
        for temp in accounts:

            headers = {
                'Accept': 'application/json, text/javascript, */*; q=0.01',
                'Accept-Language': 'en-US,en;q=0.9,vi;q=0.8',
                'Cache-Control': 'no-cache',
                # 'Connection': 'keep-alive',
                'Content-Type': 'application/json; charset=UTF-8',
                'Origin': 'https://account.garena.com',
                'Pragma': 'no-cache',
                'Referer': 'https://account.garena.com/recovery',
                'Sec-Fetch-Dest': 'empty',
                'Sec-Fetch-Mode': 'cors',
                'Sec-Fetch-Site': 'same-origin',
                'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
                'X-Requested-With': 'XMLHttpRequest',
                'sec-ch-ua': '"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
                'sec-ch-ua-mobile': '?0',
                'sec-ch-ua-platform': '"Linux"',
                'Cookie': self.get_datadome()
                # 'Cookie': 'ac_session=r3afpargoo0rugtiy4sziw6b7pv9k87x; datadome=Xwlr_G8uXEHRmIQiU0rq3BB2VEw4yH3PKCC8ljiB6gOGhKHVbDO1j3gc795ksVw1xeU1ab8MzPf53aD4TSERTLH2HA_4Vlz9FLQpx4pQU8OBpVBi65R4ShdKwxgk0WRF',
            }

            payload = {
                "app_id": 100001,
                "source": "account center",
                "account": temp
            }
            yield scrapy.Request(
                url = 'https://account.garena.com/api/account/recovery/init',
                callback=self.parse_data,
                body=json.dumps(payload),
                method="POST",
                meta={
                    "proxy": self.my_proxy,
                },
                headers= headers,
                dont_filter=True,
                errback=self.error_back_start_request,
            )

    def parse_data(self, response: Response, **kwargs):
        data = json.loads(response.text)
        yield {'test': data}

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

    def get_datadome(self):
        headers = {
            'accept': '*/*',
            'accept-language': 'en-US,en;q=0.9,vi;q=0.8',
            'cache-control': 'no-cache',
            'content-type': 'application/x-www-form-urlencoded',
            'origin': 'https://account.garena.com',
            'pragma': 'no-cache',
            'priority': 'u=1, i',
            'referer': 'https://account.garena.com/',
            'sec-ch-ua': '"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Linux"',
            'sec-fetch-dest': 'empty',
            'sec-fetch-mode': 'cors',
            'sec-fetch-site': 'same-site',
            'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36',
        }

        data = {
            'jspl': 'ceMj_PiedlgIjAUbds6OI1gWFfpUhWjsLAB9G-FFWKc-iCpK_Lw-TXqTJ8gXgC66bNBDGPwxHgVhwbIx5WzvzBF4e6HrLNp8VEYtIYEOKO0eBPyevo9bC6gNWTU44NtqMqdGLMXrUsfgOU5pSFRdH17JeerHQpjETA1eL16sdebWPI3I66XC2FTYbWWsumJs8fwfFcsx4e4C25H2cpGpqjNlINXG41yVO4XxBYPsOGerZZ2nh7R_QsLiZMPzIt8_Q-B8Whlbe-fFbioSbfp8QvUBjY-USq6uZhM9gjprlvdeVszkThLcjssgfW_YTshm-1i56hMuOnkUVlvEppOLi15oqalLm8LsefE5Gs8cW-9vgdPrnYl7ddFNjOIT__eGxqmzpf2HC3eVOHAEE0yQn5ez9OpfGMd7SOpDMp4lqZWOsv2NYY0QZka9PBuwPb6GuHm-hNuFw-0SM-odvLjBKG-HJXQONBobFlyslp0QN7giSEZF-u97GE9ZMdWYSek76VYl2GugwcH_0A_9a-S-tcx-ZiybehV3xkKe3s1fToyZcEFTFi4t2zmYpxz4HQSNL2vbKSnFAmQVQVjhztXSsbv9RnuegUwSAGV5VO7H1d3JP94lUVuBSWH1JJrdOrtOWbPqa4bN5_NY6cHsVlGCqOnuUu8Ss0LRyJ9m84CbQl7K3kxEdnR138Vs9MYp-OtjberZ70WlL59g7HB0TwWrXFhaxxRTyAKwjfwPXBIi6EJWNWEUH5DKcR1PyIu0YH2RiVG6Aez09ARjBiLhWToCZXot7K1ysd0EyTf6qenbd2XDLCSCCvTnJbNPb02Cj_5Brcx6uaqTbh8Ccbr99L0VBgemTdeLGrs4oPqHCplGsosbIxoyxoUSdS8TwG2NOCh7OZr3Sch7E-hjaewGkrBbID7EO0ILCYc76xLwfxxuYERJugwb88tUWFpgcMnIu9UhOLVEl5SekHsxweoxqPT0P8CbTfIvn0VDi7hqq0j2SPmiNbQvgqTGEUx99FInmyPxAT-5K7S7gtVLDQtExAMyZEB8-HdmYO3RyIuC5JCo1NcB_H_b4ftoYHVVFZnhwZal6tRExUxdaP6RgaiSIUM_Dz_jn3WyP1bwkpEu6lhMhUB0-BJbbNZJNVUU9Ps4XVRQywX2C7bchLQwvNgURsGOJSoOsSZPkjuLF99Mr6FKnNWD0O4YtJi3sJBYppUhNWi3bTIBRQR1_YY4GcK-P7II55b3RQX6B07384jdjpQmeGavMVHPu3O7zdM_gN7ABKMg-XAfhNU94Wae8NFZI2Bcd24OIrOe5QPda1qhQNXhIjHJebRW4y_xmHAGJbNLHtTUKqxT9Kv-IFHLXj0W8VGfD9pyTNT_AqFKJIlg1nRLuJ-WBUajGeMyVwa5wj8GMXU-G2ar_GlhENdW9SEMQ49Z2wVi5tZytBCCsln4Os-xJ9iKpVFargo1TIkyl2o3IzQqZVPjbO-ZFB43iN2OvRzW1JE24wf2aq768atboJevuleegcVWo2PvvdqZfmKG8bXMOYZ7CKYwPw6_2hfV7d-eEE6Hb-SJ5p5ZcTfr2ZEUUilMUmbGV6hUirWRE1PF9dFE4Mr2qfARZh4lQEluSGM0oBqLoa_H5X0ySvTRnpugSgh2aNt2SuEch05HU6MR8eHtkroVXAu8MTbSI9LazTvoVnH0jUn88NYk1cPqq2c9ARRmthchW9x2N8pvjyzPI6H8QP86vJD-zOUlG5f-4ZlhxFLltwUJdZB18OziJEvIxAEj29-8vTTsQg54Ej-tstQ6KqkReRtljSCQfArbexr9YdRlmKxBd_dtn1VcJWKYOohJufiZ9HIkw9OcX89UmBFTp-BmiDUJjgPDvVfVxtOVZHwjXYrINu7BPa4Mz3fqp4VNatW8PVzU64m78fW1JId5T9ZWjn6zRCc5K0-yizvoznDSvACxb-SDgYbRIFh4M5bQhv8mrg9Fn_4hhlg2CqA24bFurkaU_a3N2Wu9EgwhOOBdy7yINkWKXeRdCYoAYMWEHe35ElTLpBtllSzsgqH5AL-oOMAiM2bsFqkYsBGZ37FyAKKgdQt6pgKPdx9TKbawlCsmSHm3X97972BY-hVN7aXMF7A2ncHkzk6j6rhjGxV8TUehxcpSlLTbqOGNQdcOfBbmRbCRvSl-uoAEidz_9xlnkktwfPsAg-nO860K7KXIwTsDBfSYrefIVPEyQH4yIagfLbkVBTZP8RpF9J6GtKcX9x3gfCzwkb-4JrQ0SzPkSJYjl-4Rs6RSShB1m8lhm4W2lyPdJe86f_S2Ty7qgdazEigvilw0NmZkLVHkl1H1X8Bw_4_3e2z0bhYw59nlPJcbsl1O7hHYb7ozyfkRegEkTgCCoNcecoBRrCoZUg7_js74mbcToUeR47gCZlNDHzyPv2FUFfXNX2VOOlW7zu9-SwA1tcCdnYT9ohc13Q2dgnHBSw3RYovRWmiJXNKAYy2KDKjEUC29JKUy84tyRDrUrV6nLZtR_rXwI6pDtVdrhqj0SEvd5cVNbaEkjTM_mnjXiBL5Lenq24WO7KWyHAe19IVuGYDj47UeGzIL91N227dF1A1x9UnF1aI-hCKp7G2GFefI041E4pdLKDKQ8NNo0Pv_Qm68rdNLHYtzqpBtaEYVEQ3JCNRDaGY0il9RXmkQgvBV8bjhu0x16l1oUca_CZA1mJJgYS2soRFsISwNV194_UJhwjhZScdfP6USaDJ77gTauI4FN2nyspj3GnZmWBQ34q-CHj8dn-VLic6JCF8hdbncN-NPlg8AbR4p9JA6PHQU6sD3JmoPH0UEJ9kezDIICKVdO0OFZC7eJiyYSgkDHToky3N1WlDQsstAYUmCY8zgug4-FpSDiB932OFcjI5YJWybrykgo75XfXuYowWFekhJBiAqWRRPM7w-FE1rvQnwhipvAoxPJRadnK_wudqvL0ImsWoLBnY7-SR70aHiijZnAt6EQS90OJpe3p3dlbg9ZDKzZTPg8XXiQX0UvaDzTHL-9KfhiNkVZIPVNqSjS_VH6BMl2bmNuUfxv9xjbjHmn1OL35mO0dFT2JC8PpFVBSt05PQ1Rl3vH1VLVcjd2nsFkLB5Tf-cFjzho3I6R-n7mHei6lPueAtQmzYz1l2TlFO3tdBPwOW9b7G0s8AUPLUl0eca5RRCnmUYOgsWSb_1BLCdrABgZ_QKBmbWyVKKypKs4pki18fvXgcMf-2DNbZ1dLD3FBdEB2VPS2GTAfwXqzOFYtmfbqYJasLVBgi0inKjOhMLGnrviMT-S4VXt7Nd5uOS66FgMqB5CzilQyXgEQzexCL1A8dzI9eXA-tGrIPA6UxgDJgIs4BbFhIBI1ybSNN6TerS4T7euW3rVcaGMYqUt_vQMBEsZb77J43B82MtLZ3n-M8-SsdHTyXgg9uoItT0mLB0pXi-53cxMGBJIOG5KlknbUm5VXOzLrtLDhNeRAu2Sagdkiz-OYyOev1Yj5cQ-y76kTarOEtq77bpcrGqEKkiZdMNK4U5MonabiDQgMY-uJe8pHSgryDF6yKWNXZiZkSotkWhqfOln7H9yeQ1gZyTW5UF-UXKklfDSqoKlI0LgRWN_wEafiV3-hpgfeOqGL690OJ62lS41IoBd_Fz_rGqVTjMOGqOHvVWuIxbYVJTodxBepZaWGoshEF7k7CwyFUNVN0FuGA2guBWnxf0u9isxiWAtghCrDUCB84_4RqLmdAXBWp-8JPl03vR2OlAZIrrwN3MpStjXQJZHicGlu-BvUsQWYo8FgIjOcxz_j2tr0g9p9IUrJnAxTA1h0yA09O-VHiiUksgTEC0b393K65UJNGAw4KbzEliURfr2U4wJh_gwoUoxhtOdu5dKbR_-Tdqt1anxSqUZ5rh8sWM8giX9g6IG-cZZVlwse__EDtGQybzn8B4sHZckxDoDp1OQlqm4vRF6hSxmvV7Ej_amuzKCPtMMGfrRwHz8FTpikeJUR_rV0QOYr4fJOcJfE456dyfsKgiwHDxaVxmC05-NWRZXmqR05HW9jEDT3fD6fSxeAUQXloIiYcU0XCK3Tn7U2HM6tFYwdravqSnNULP2vTuR4eO8UkHP-avw0P08UYvHAkhOH9L1QWaHbmqHuwbowcm7kB-UzxxBu2gqSGMVmuREHE1qUy8DdTIMrean5tOVl0HSCVxtnxo65K3wY5uL-7gdfekqo0j5krphgot44QhWwBLbUHLiSxFSd7f00rnNZUxG1ti-Iiv22XqYj9v6_qil5rFN0ardWTsFxQbTYSi6sOSt6Aa6SxjcNQmgY_MU5fAFSQE2RHPAmsnAscr-di8dKCFLiarG4CqdHlcQW9h4ILUUqqJ68s3uEPZj3D-gw_TxBYGrgErOaZIW0JvHSU8WhI-YQWUw1HL9pvpCcdEkBnFoc2rbTsv5YNvvMVCXcRP12j9jRdrCiUeRL_h0K9JTPAMReWnyEvG2mEdAD_yDRCCliM9LA3oJUPcoRtXiHjiDJXJ8sE9m2E4FVUE_c7z6tBcqfJl7S4HPtZDg9wziMtsssnkbl048oOUDsHVcEWDsBJk3GH9EjWoEOSl-EM3XVDYqczE6L_Kpyv2mqm-_NDKyOXlErTx2ZNj4wr9ladIkeLE_1j8PSx2_LXDqXpSTBqHLn6rqv4fMGFXQGSFxPG1BJDtINhXgXZyCcm2BOcEp-XofhYH-WxUwfIK1XH_NSNhf32sFaEeR5ad_5gDSRNbAevH74pKIkCsj9Avk49YyLSEmdQhq41VmAi1FKYvE04tO_OsBn9zmFC62vt3C8DNsTCEc4LN9U2UbJQMeBN1rwVKNH-x1_hW9ZltKhXQjvnOJ76j6VsSkI4S08ZG',
            'eventCounters': '[]',
            'jsType': 'ch',
            'cid': 'pJbJKyAEn80izwZfAoMdzV~lzpxtU~l4SJU5LstS_tC2GXI8D7zV4Z3vfYyXQDoJdRjfkkJeQdFaSB15gWeZQ_clcORWcpUZlm~SyJLyTZui6XFVaJZUtIfXIeP7cM1l',
            'ddk': 'AE3F04AD3F0D3A462481A337485081',
            'Referer': 'https%3A%2F%2Faccount.garena.com%2Frecovery%23%2F',
            'request': '%2Frecovery%23%2F',
            'responsePage': 'origin',
            'ddv': '5.6.1',
        }
        proxies = {
            'http': 'http://127.0.0.1:9090',
            'https': 'http://127.0.0.1:9090'
        }
        response = requests.post('https://datadome.garena.com/js/', headers=headers, data=data, proxies = proxies)
        # print(response.status_code)
        data = json.loads(response.text)
        # print(data['cookie'].split(';')[0])
        return data['cookie'].split(';')[0]