import asyncio
import json
import os
from datetime import datetime

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

from config import KAFKA_CONFIG, TOPIC_CONFIG
from utils import calculate_moving_average, calculate_volatility, calculate_vwap


class StockConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            TOPIC_CONFIG['input_topic'],
            bootstrap_servers=KAFKA_CONFIG['bootstrap_servers'],
            security_protocol=KAFKA_CONFIG['security_protocol'],
            sasl_mechanism=KAFKA_CONFIG['sasl_mechanism'],
            sasl_plain_username=KAFKA_CONFIG['sasl_plain_username'],
            sasl_plain_password=KAFKA_CONFIG['sasl_plain_password'],
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='stock-consumer-group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_CONFIG['bootstrap_servers'],
            security_protocol=KAFKA_CONFIG['security_protocol'],
            sasl_mechanism=KAFKA_CONFIG['sasl_mechanism'],
            sasl_plain_username=KAFKA_CONFIG['sasl_plain_username'],
            sasl_plain_password=KAFKA_CONFIG['sasl_plain_password'],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        self.stock_data = {}
        self.volume_threshold = 1000  # Example threshold
        self.sector = "Technology"  # Placeholder - replace with actual sector logic
        self.summary_interval = 60  # Seconds

    async def consume(self):
        """
        Consumes messages from the input topic, performs calculations,
        detects anomalies, and sends notifications and summaries.
        """
        print("Consumer started. Listening for messages...")
        try:
            for message in self.consumer:
                stock = message.value
                symbol = stock['symbol']
                price = stock['price']
                timestamp = stock['timestamp']
                volume = stock.get('volume', 100)  # Assume a default volume if not provided

                print(f"Received: {stock}")

                if symbol not in self.stock_data:
                    self.stock_data[symbol] = {
                        'prices': [],
                        'volumes': [],
                        'timestamps': [],
                        'sector': self.sector
                    }

                self.stock_data[symbol]['prices'].append(price)
                self.stock_data[symbol]['volumes'].append(volume)
                self.stock_data[symbol]['timestamps'].append(timestamp)

                # Calculations
                moving_average = calculate_moving_average(self.stock_data[symbol]['prices'], window=5)
                volatility = calculate_volatility(self.stock_data[symbol]['prices'], window=10)
                vwap = calculate_vwap(self.stock_data[symbol]['prices'], self.stock_data[symbol]['volumes'])

                print(f"Calculations - Symbol: {symbol}, Moving Average: {moving_average}, Volatility: {volatility}, VWAP: {vwap}")

                # Anomaly Detection
                if volume > self.volume_threshold * 5:  # Example anomaly condition
                    alert_message = f"Volume burst detected for {symbol} at {timestamp}: Volume = {volume}"
                    self.send_alert(alert_message)

        except KafkaError as e:
            print(f"Kafka error: {e}")
        except Exception as e:
            print(f"Unexpected error: {e}")
        finally:
            self.consumer.close()
            self.producer.close()

    async def send_alert(self, message):
        """
        Sends an alert message to the alerts topic.
        """
        try:
            self.producer.send(TOPIC_CONFIG['alerts_topic'], value=message)
            self.producer.flush()
            print(f"Sent alert: {message}")
        except KafkaError as e:
            print(f"Failed to send alert: {e}")

    async def emit_sector_summaries(self):
        """
        Emits sector summaries to the summary topic every minute.
        """
        while True:
            await asyncio.sleep(self.summary_interval)
            summaries = self.calculate_sector_summaries()
            for sector, summary in summaries.items():
                try:
                    self.producer.send(TOPIC_CONFIG['summary_topic'], value=summary)
                    self.producer.flush()
                    print(f"Sent summary for {sector}: {summary}")
                except KafkaError as e:
                    print(f"Failed to send summary for {sector}: {e}")

    def calculate_sector_summaries(self):
        """
        Calculates sector summaries based on the current stock data.
        """
        sector_data = {}
        for symbol, data in self.stock_data.items():
            sector = data['sector']
            if sector not in sector_data:
                sector_data[sector] = {
                    'total_volume': 0,
                    'average_price': 0,
                    'num_stocks': 0
                }
            sector_data[sector]['total_volume'] += sum(data['volumes'])
            sector_data[sector]['average_price'] += sum(data['prices'])/len(data['prices'])
            sector_data[sector]['num_stocks'] += 1

        summaries = {}
        for sector, data in sector_data.items():
            if data['num_stocks'] > 0:
                summaries[sector] = {
                    'sector': sector,
                    'average_volume': data['total_volume'] / data['num_stocks'],
                    'average_price': data['average_price'] / data['num_stocks'],
                    'timestamp': datetime.now().isoformat()
                }
        return summaries


async def main():
    consumer = StockConsumer()
    consumer_task = asyncio.create_task(consumer.consume())
    summary_task = asyncio.create_task(consumer.emit_sector_summaries())

    await asyncio.gather(consumer_task, summary_task)


if __name__ == "__main__":
    asyncio.run(main())
