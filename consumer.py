import asyncio
import json
import os
from datetime import datetime

import numpy as np
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

from config import KAFKA_CONFIG, TOPIC_CONFIG
from utils import calculate_moving_average, calculate_volatility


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
        self.classification_interval = 20  # Seconds

    async def consume(self):
        """
        Consumes messages from the input topic, performs calculations,
        and sends market classifications to the summary topic.
        """
        print("Consumer started. Listening for messages...")
        try:
            for message in self.consumer:
                stock = message.value
                symbol = stock['symbol']
                price = stock['price']
                timestamp = stock['timestamp']

                print(f"Received: {stock}")

                if symbol not in self.stock_data:
                    self.stock_data[symbol] = {
                        'prices': [],
                        'timestamps': []
                    }

                self.stock_data[symbol]['prices'].append(price)
                self.stock_data[symbol]['timestamps'].append(timestamp)

        except KafkaError as e:
            print(f"Kafka error: {e}")
        except Exception as e:
            print(f"Unexpected error: {e}")
        finally:
            self.consumer.close()
            self.producer.close()

    async def emit_market_classifications(self):
        """
        Emits market classifications to the summary topic every 20 seconds.
        """
        while True:
            await asyncio.sleep(self.classification_interval)
            classifications = self.classify_markets()
            for symbol, classification in classifications.items():
                try:
                    self.producer.send(TOPIC_CONFIG['summary_topic'], value=classification)
                    self.producer.flush()
                    print(f"Sent classification for {symbol}: {classification}")
                except KafkaError as e:
                    print(f"Failed to send classification for {symbol}: {e}")

    def classify_markets(self):
        """
        Classifies the market for each symbol based on moving average, volatility,
        derivative of volatility, and rolling returns.
        """
        classifications = {}
        for symbol, data in self.stock_data.items():
            prices = data['prices']
            if len(prices) < 20:  # Need at least 20 data points for calculations
                classifications[symbol] = {'symbol': symbol, 'classification': 'Illiquid / Low activity', 'timestamp': datetime.now().isoformat()}
                continue

            # Calculate indicators
            moving_average = calculate_moving_average(prices, window=10)
            volatility = calculate_volatility(prices, window=10)
            rolling_returns = np.diff(prices)

            # Derivative of volatility (using a simple difference)
            if len(prices) > 21:
                volatility_prev = calculate_volatility(prices[:-1], window=10)
                derivative_volatility = volatility - volatility_prev
            else:
                derivative_volatility = 0

            # Classify market
            if moving_average is not None and prices[-1] > moving_average and np.mean(rolling_returns[-5:]) > 0:
                classification = 'Trending Up'
            elif moving_average is not None and prices[-1] < moving_average and np.mean(rolling_returns[-5:]) < 0:
                classification = 'Trending Down'
            elif abs(derivative_volatility) > 0.1:
                classification = 'Volatile'
            elif volatility < 0.01:
                classification = 'Sideways'
            else:
                classification = 'Mean Reverting'

            classifications[symbol] = {'symbol': symbol, 'classification': classification, 'timestamp': datetime.now().isoformat()}
        return classifications

async def main():
    consumer = StockConsumer()
    consumer_task = asyncio.create_task(consumer.consume())
    classification_task = asyncio.create_task(consumer.emit_market_classifications())

    await asyncio.gather(consumer_task, classification_task)


if __name__ == "__main__":
    asyncio.run(main())
