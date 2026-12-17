import logging
import kafka as kafka
import os, json
from datetime import datetime
import pytz
from scrapy.utils.project import get_project_settings

class KafkaLoggingHandler(logging.Handler):
    def __init__(self):
        super().__init__()       
        self.settings = get_project_settings()
        self.producer = kafka.KafkaProducer(
            bootstrap_servers=self.settings['KAFKA_BOOTSTRAP_SERVERS'],
            security_protocol=self.settings['KAFKA_SECURITY_PROTOCOL'],
            ssl_cafile=self.settings['KAFKA_SSL_CAFILE'],
            ssl_keyfile=self.settings['KAFKA_SSL_KEYFILE'],
            ssl_certfile=self.settings['KAFKA_SSL_CERTFILE'],
            ssl_check_hostname=self.settings['KAFKA_SSL_CHECK_HOSTNAME'],           
            api_version=(1, 0, 0)
        )        
        self.topic = 'crawler-spider-log'  
        self.spider_name = self.settings['BOT_NAME']   
        self.task_id = os.environ.get('CRAWLAB_TASK_ID')

    def emit(self, record):
        try:           
            log_message = self.format(record)
            if 'CRAWLER-MONITOR' in log_message:
                timestamp = int(record.created)
                dt = datetime.fromtimestamp(timestamp, pytz.utc)
                dt_bangkok = dt.astimezone(pytz.timezone('Asia/Bangkok'))
                formatted_time = dt_bangkok.strftime('%Y-%m-%d %H:%M:%S')
                log_entry = {
                    'msg':  f'{formatted_time} [{self.spider_name}] {record.levelname}: {log_message}',
                    'level': record.levelname,
                    'message': log_message,
                    'asctime': formatted_time,                    
                    'name': record.name,                   
                    'spider_name': self.spider_name,
                    'task_id': self.task_id
                }           
                self.producer.send(topic=self.topic, value=json.dumps(log_entry).encode('utf-8'))
                #self.producer.flush()
        except Exception as e:
            logging.error(f'Can not send to kafka: {e}')    
 