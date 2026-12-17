import json
import logging
import kafka as kafka
from scrapy.exceptions import DropItem
from scrapy.utils.project import get_project_settings
import urllib3, time, copy

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
from elasticsearch import Elasticsearch
from datetime import timezone, datetime


class WsjPipeline:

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
        self.topic = self.settings["KAFKA_TOPIC_OUTPUT"]
        self.topic_image = self.settings["KAFKA_TOPIC_IMAGES"]
        self.topic_profile_extra = self.settings["KAFKA_TOPIC_PROFILE_EXTRA"]
        self.bot_name = self.settings["BOT_NAME"]
        logging.getLogger("kafka").setLevel(logging.ERROR)

    def send_kafka(self, topic, key, value):
        try:
            self.producer.send(
                topic=f"{topic}",
                value=json.dumps(value).encode("utf-8"),
            )
            # logging.info(f"[{self.bot_name}] {message} success")
        except Exception as e:
            # logging.error(f"[{self.bot_name}] Elasticsearch send item {entry_rowkey} to {es_index} error, {e}")
            logging.error(f"[{self.bot_name}] Send message to kafka error, {e}")

    def open_spider(self, spider):
        # Opening files to write data when the spider starts
        """self.forum_file = open(f'{spider.settings["PARSED_DATA_DIR_NAME"]}/forums.jsonl', 'w')
        self.topic_file = open(f'{spider.settings["PARSED_DATA_DIR_NAME"]}/topics.jsonl', 'w')
        self.message_file = open(f'{spider.settings["PARSED_DATA_DIR_NAME"]}/messages.jsonl', 'w')
        self.users_file = open(f'{spider.settings["PARSED_DATA_DIR_NAME"]}/users.jsonl', 'w')
        """

    def close_spider(self, spider):
        # Closing files after the spider has completed its work
        """self.forum_file.close()
        self.topic_file.close()
        self.message_file.close()
        self.users_file.close()"""

    def process_item(self, item, spider):
        item_data = item
        if "image" in item:
            item_data = item_data["image"]
            self.send_kafka(self.topic_image, "", item_data)

        elif "news" in item:
            item_data = item_data["news"]
            # profile_id = item_data["profile_id"]
            self.send_kafka(self.topic, "", dict(item_data))
        elif "test" in item:
            item_data = item_data["test"]
            # profile_id = item_data["profile_id"]
            # self.send_kafka(self.topic, "", dict(item_data))
        return item_data

    def validate_topic(self, adapter, spider):
        if any((not adapter.get("parent_id"),)):
            raise DropItem(f"Have no parent_id: {adapter['url']}")
