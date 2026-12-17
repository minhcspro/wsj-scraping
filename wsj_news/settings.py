# Scrapy settings for Wsj project
#
# For simplicity, this file contains only settings considered important or
# commonly used. You can find more settings consulting the documentation:
#
#     https://docs.scrapy.org/en/latest/topics/settings.html
#     https://docs.scrapy.org/en/latest/topics/downloader-middleware.html
#     https://docs.scrapy.org/en/latest/topics/spider-middleware.html

BOT_NAME = "wsj_news"
ROOT_FOLDER = "wsj_news"
SPIDER_MODULES = ["wsj_news.spiders"]
NEWSPIDER_MODULE = "wsj_news.spiders"

# Crawl responsibly by identifying yourself (and your website) on the user-agent
USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36"

# Obey robots.txt rules
ROBOTSTXT_OBEY = False

# Configure maximum concurrent requests performed by Scrapy (default: 16)
CONCURRENT_REQUESTS = 16
DOWNLOAD_TIMEOUT = 200
RETRY_ENABLED = True
RETRY_TIMES = 3
# DOWNLOAD_FAIL_ON_DATALOSS = False

# Configure a delay for requests for the same website (default: 0)
# See https://docs.scrapy.org/en/latest/topics/settings.html#download-delay
# See also autothrottle settings and docs
DOWNLOAD_DELAY = 0.3
# The download delay setting will honor only one of:
CONCURRENT_REQUESTS_PER_DOMAIN = 200
CONCURRENT_REQUESTS_PER_IP = 200

# Disable cookies (enabled by default)
COOKIES_ENABLED = False

COOKIES_DEBUG = False

# Disable Telnet Console (enabled by default)
TELNETCONSOLE_ENABLED = False

# Override the default request headers:
# DEFAULT_REQUEST_HEADERS = {
#    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
#    "Accept-Language": "en",
# }

# Enable or disable spider middlewares
# See https://docs.scrapy.org/en/latest/topics/spider-middleware.html
# SPIDER_MIDDLEWARES = {
#    "wsj_news.middlewares.WsjSpiderMiddleware": 543,
# }

# Enable or disable downloader middlewares
# See https://docs.scrapy.org/en/latest/topics/downloader-middleware.html
DOWNLOADER_MIDDLEWARES = {
    #'scrapy_splash.SplashCookiesMiddleware': 723,
    #'scrapy_splash.SplashMiddleware': 725,
    "scrapy.downloadermiddlewares.httpcompression.HttpCompressionMiddleware": 210,
    #'scrapy.downloadermiddlewares.useragent.UserAgentMiddleware': 400,
    "wsj_news.middlewares.WsjDownloaderMiddleware": 300,
    "wsj_news.middlewares.ErrorMiddleware": 400,
    "wsj_news.middlewares.RequestsDownloaderMiddleware": 500,
    "scrapy.downloadermiddlewares.tldextract.TLDExtractMiddleware": None,
    "scrapy.downloadermiddlewares.redirect.RedirectMiddleware": 600,
}
REDIRECT_ENABLED = True
# Enable or disable extensions
# See https://docs.scrapy.org/en/latest/topics/extensions.html
# EXTENSIONS = {
#    "scrapy.extensions.telnet.TelnetConsole": None,
# }

# Configure item pipelines
# See https://docs.scrapy.org/en/latest/topics/item-pipeline.html
ITEM_PIPELINES = {
    "wsj_news.pipelines.WsjPipeline": 300,
}

# Enable and configure the AutoThrottle extension (disabled by default)
# See https://docs.scrapy.org/en/latest/topics/autothrottle.html
# AUTOTHROTTLE_ENABLED = True
# The initial download delay
# AUTOTHROTTLE_START_DELAY = 5
# The maximum download delay to be set in case of high latencies
# AUTOTHROTTLE_MAX_DELAY = 60
# The average number of requests Scrapy should be sending in parallel to
# each remote server
# AUTOTHROTTLE_TARGET_CONCURRENCY = 1.0
# Enable showing throttling stats for every response received:
# AUTOTHROTTLE_DEBUG = False

# Enable and configure HTTP caching (disabled by default)
# See https://docs.scrapy.org/en/latest/topics/downloader-middleware.html#httpcache-middleware-settings
# HTTPCACHE_ENABLED = True
# HTTPCACHE_EXPIRATION_SECS = 3600
# HTTPCACHE_DIR = "httpcache"
# HTTPCACHE_IGNORE_HTTP_CODES = []
# HTTPCACHE_STORAGE = "scrapy.extensions.httpcache.FilesystemCacheStorage"

# Set settings whose default value is deprecated to a future-proof value
REQUEST_FINGERPRINTER_IMPLEMENTATION = "2.7"
TWISTED_REACTOR = "twisted.internet.asyncioreactor.AsyncioSelectorReactor"
FEED_EXPORT_ENCODING = "utf-8"

# LOG_FILE = os.getenv("SCRAPY_LOG_FILE", "log.txt")
LOG_ENABLED = True
LOG_LEVEL = "INFO"
LOG_FORMAT = f"%(asctime)s [{BOT_NAME}] %(levelname)s: %(message)s"
LOG_FILE = None

# KAFKA_BOOTSTRAP_SERVERS = ['dev-cm-kafka-headless.dev-common:9092']
KAFKA_BOOTSTRAP_SERVERS = ["127.0.0.1:30390"]
KAFKA_SECURITY_PROTOCOL = "SSL"
# KAFKA_SECURITY_PROTOCOL = "PLAINTEXT"

KAFKA_SSL_CAFILE = "wsj_news/ssl/ca.pem"
KAFKA_SSL_KEYFILE = "wsj_news/ssl/key.pem"
KAFKA_SSL_CERTFILE = "wsj_news/ssl/certificate.pem"
KAFKA_SSL_CHECK_HOSTNAME = False
KAFKA_GROUP_ID = "group-wsj-news1"
KAFKA_AUTO_OFFSET_RESET = "earliest"

KAFKA_TOPIC_PREFIX = "crawler"
KAFKA_TOPIC_INPUT = "crawler-profile-scheduler-wsj-post"
KAFKA_TOPIC_OUTPUT = "crawler-post"
# KAFKA_TOPIC_PROFILE_EXTRA = "crawler-profile-extra-info"
KAFKA_TOPIC_IMAGES = "crawler-images-incoming-high-priorities"
KAFKA_TOPIC_IMAGES_RETRY = "crawler-images-incoming-retry"

# REDIS
REDIS_CACHE_LINK = "cache:crawl"
REDIS_HOST = "127.0.0.1"
REDIS_PORT = 30996
REDIS_DB = 0

# Es
# ES_HOST = "http://127.0.0.1:30584"
ES_HOST = "http://127.0.0.1:31407"
ES_INDEX_CRAWLED_TIME = "crawler-profiles"
ES_INDEX = "profiles"
ES_QUERY = {"sort": {"inserted_time": "DESC"}}

# API
API_GATE_WAY = "https://crawler-dev-profiles.example.local/"
API_GATE_WAY_TEMPLATES = "https://crawler-dev-profiles.example.local/templates"
API_KEY_TEMPLATES = "your_secret_here"
API_KEY_APP = "your_secret_here"
END_POINT_API = "https://crawler-dev-profiles.example.local"

# IDM
IDM_DOMAIN = "https://idm-upload.servicesmic.org"
IDM_API_KEY = "your_secret_here"

# dev
# PROXY = 'http://127.0.0.1:8081'
# PROXY_4G = "http://127.0.0.1:8081"
# local
PROXY = "http://127.0.0.1:3128"
PROXY_4G = "http://127.0.0.1:3129"
# PROXY_LIST = ["http://127.0.0.1:3128", "http://127.0.0.1:3129"]
# HTTP_PROXY="http://127.0.0.1:3128"
WRITE_TOKEN = "xxx"