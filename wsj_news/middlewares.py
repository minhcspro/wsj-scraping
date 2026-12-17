# Define here the models for your spider middleware
#
# See documentation in:
# https://docs.scrapy.org/en/latest/topics/spider-middleware.html

from scrapy import signals

# useful for handling different item types with a single interface
from itemadapter import is_item, ItemAdapter
from scrapy.exceptions import IgnoreRequest


class WsjSpiderMiddleware:
    # Not all methods need to be defined. If a method is not defined,
    # scrapy acts as if the spider middleware does not modify the
    # passed objects.

    @classmethod
    def from_crawler(cls, crawler):
        # This method is used by Scrapy to create your spiders.
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_spider_input(self, response, spider):
        # Called for each response that goes through the spider
        # middleware and into the spider.

        # Should return None or raise an exception.
        return None

    def process_spider_output(self, response, result, spider):
        # Called with the results returned from the Spider, after
        # it has processed the response.

        # Must return an iterable of Request, or item objects.
        for i in result:
            yield i

    def process_spider_exception(self, response, exception, spider):
        # Called when a spider or process_spider_input() method
        # (from other spider middleware) raises an exception.

        # Should return either None or an iterable of Request or item objects.
        pass

    def process_start_requests(self, start_requests, spider):
        # Called with the start requests of the spider, and works
        # similarly to the process_spider_output() method, except
        # that it doesn’t have a response associated.

        # Must return only requests (not items).
        for r in start_requests:
            yield r

    def spider_opened(self, spider):
        spider.logger.info("Spider opened: %s" % spider.name)


class WsjDownloaderMiddleware:
    # Not all methods need to be defined. If a method is not defined,
    # scrapy acts as if the downloader middleware does not modify the
    # passed objects.

    @classmethod
    def from_crawler(cls, crawler):
        # This method is used by Scrapy to create your spiders.
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_request(self, request, spider):
        # Called for each request that goes through the downloader
        # middleware.

        # Must either:
        # - return None: continue processing this request
        # - or return a Response object
        # - or return a Request object
        # - or raise IgnoreRequest: process_exception() methods of
        #   installed downloader middleware will be called
        return None

    def process_response(self, request, response, spider):
        # Called with the response returned from the downloader.

        # Must either;
        # - return a Response object
        # - return a Request object
        # - or raise IgnoreRequest
        return response

    def process_exception(self, request, exception, spider):
        # Called when a download handler or a process_request()
        # (from other downloader middleware) raises an exception.

        # Must either:
        # - return None: continue processing this exception
        # - return a Response object: stops process_exception() chain
        # - return a Request object: stops process_exception() chain
        pass

    def spider_opened(self, spider):
        spider.logger.info("Spider opened: %s" % spider.name)


class ErrorMiddleware:
    @classmethod
    def from_crawler(cls, crawler):
        # This method is used by Scrapy to create your spiders.
        s = cls(crawler.spider)
        return s

    def __init__(self, spider):
        self.logger = spider.logger

    def process_exception(self, request, exception, spider):
        if exception and not isinstance(exception, IgnoreRequest):
            try:
                url = request.url
                id_web = request.meta["source"]["id"]
            except:
                id_web = ""
            self.logger.error(f"[{url}] Exception: Profile {id_web} - {exception}")

    def process_response(self, request, response, spider):
        if response.status >= 400:
            # Handle the error response
            self.handle_error(request, response, spider)
            # Return None to drop the request or modify the response as needed
            return response
        else:
            # Return the response to continue processing
            return response

    def handle_error(self, request, response, spider):
        # Handle the error response here
        url = request.url
        status_code = response.status
        try:
            id_web = request.meta["source"]["id"]
        except:
            id_web = ""

        if status_code == 400:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Bad Request."
            )
        elif status_code == 401:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Unauthorized."
            )
        elif status_code == 403:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Forbidden."
            )
        elif status_code == 404:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Not Found."
            )
        elif status_code == 405:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Method Not Allowed."
            )
        elif status_code == 406:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Not Acceptable."
            )
        elif status_code == 407:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Proxy Authentication Required."
            )
        elif status_code == 408:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Request Timeout."
            )
        elif status_code == 429:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Too Many Requests"
            )
        elif status_code == 500:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Internal Server Error."
            )
        elif status_code == 502:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Bad Gateway."
            )
        elif status_code == 503:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Service Unavailable."
            )
        elif status_code == 504:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - {status_code} Gateway Timeout."
            )
        else:
            self.logger.error(
                f"[{url}] Response: Profile {id_web} - Unknown response: "
                "{}".format(status_code)
            )


from scrapy import signals
import json
import time, copy
from scrapy.utils.project import get_project_settings
import kafka as kafka
from urllib.parse import urlparse


class RequestsDownloaderMiddleware:
    def __init__(self):
        self.settings = get_project_settings()
        self.producer = kafka.KafkaProducer(
            bootstrap_servers=self.settings["KAFKA_BOOTSTRAP_SERVERS"],
            security_protocol=self.settings["KAFKA_SECURITY_PROTOCOL"],
            ssl_cafile=self.settings["KAFKA_SSL_CAFILE"],
            ssl_keyfile=self.settings["KAFKA_SSL_KEYFILE"],
            ssl_certfile=self.settings["KAFKA_SSL_CERTFILE"],
            ssl_check_hostname=self.settings["KAFKA_SSL_CHECK_HOSTNAME"],
            api_version=(1, 0, 0),
        )
        self.topic_requests = "crawler-requests"

    @classmethod
    def from_crawler(cls, crawler):
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def send_kafka(self, topic, value):
        try:
            self.producer.send(topic=topic, value=json.dumps(value).encode("utf-8"))
        except Exception as e:
            raise Exception(e)

    def process_response(self, request, response, spider):
        domain = urlparse(response.url).netloc
        try:
            if (
                response.status != 200
                and "idm-upload.servicesmic.org" not in request.url
                and response.status != 201
            ):
                try:
                    spider.logger.error(
                        f"[CRAWLER-MONITOR] [{spider.name}] [ERROR] [{request.meta['source']['profile_id']}] url: {request.url} status: {response.status}, response: {response.text}"
                    )
                except:
                    spider.logger.error(
                        f"[CRAWLER-MONITOR] [{spider.name}] [ERROR] url: {request.url}, status: {response.status}"
                    )

            data = {
                "url": response.url,
                "domain": domain,
                "status_code": response.status,
                "spider_name": spider.name,
                "created_time": int(time.time()) * 1000,
                "channel_name": "reviewapp",
            }
            self.send_kafka(self.topic_requests, data)
        except Exception as e:
            spider.logger.error(
                f"[CRAWLER-MONITOR] [{spider.name}] [ERROR] [process_response_request_middle] [{request.meta['source']['profile_id']}] url: {request.url} msg: {e}"
            )
            pass
        return response

    def process_exception(self, request, exception, spider):
        domain = urlparse(request.url).netloc
        try:
            try:
                spider.logger.error(
                    f"[CRAWLER-MONITOR] [{spider.name}] [ERROR] [{request.meta['source']['profile_id']}] url: {request.url}, {str(exception)}"
                )
            except:
                spider.logger.error(
                    f"[CRAWLER-MONITOR] [{spider.name}] [ERROR] In process_exception, url: {request.url}, {str(exception)}"
                )
            data = {
                "url": request.url,
                "domain": domain,
                "status_code": 503,
                "spider_name": spider.name,
                "created_time": int(time.time()) * 1000,
                "channel_name": "reviewapp",
            }
            self.send_kafka(self.topic_requests, data)
        except Exception as e:
            spider.logger.error(
                f"[CRAWLER-MONITOR] [{spider.name}] [ERROR] [process_exception_request_middle] [{request.meta['source']['profile_id']}] url: {request.url} msg: {e}"
            )
            pass

    def spider_opened(self, spider):
        spider.logger.info("Spider opened: %s" % spider.name)
