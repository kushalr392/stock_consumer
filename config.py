import os

KAFKA_CONFIG = {
    'bootstrap_servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
    'security_protocol': os.getenv('KAFKA_SECURITY_PROTOCOL', 'SASL_PLAINTEXT'),
    'sasl_mechanism': os.getenv('KAFKA_SASL_MECHANISM', 'SCRAM-SHA-512'),
    'sasl_plain_username': os.getenv('KAFKA_SASL_USERNAME'),
    'sasl_plain_password': os.getenv('KAFKA_SASL_PASSWORD')
}

TOPIC_CONFIG = {
    'input_topic': os.getenv('KAFKA_INPUT_TOPIC', 'input_topic'),
    'alerts_topic': os.getenv('KAFKA_ALERTS_TOPIC', 'alerts_topic'),
    'summary_topic': os.getenv('KAFKA_SUMMARY_TOPIC', 'summary_topic')
}