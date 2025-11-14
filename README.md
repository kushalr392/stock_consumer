# Kafka Consumer for Stock Market Classification

This application consumes stock data from a Kafka topic, performs real-time market classification,
and publishes the classifications to another Kafka topic.

## Prerequisites

*   Docker
*   Docker Compose (optional)
*   Kafka cluster

## Configuration

1.  Create a `.env` file in the root directory.
2.  Populate the `.env` file with your Kafka configuration, including:

    *   `KAFKA_BOOTSTRAP_SERVERS`
    *   `KAFKA_SECURITY_PROTOCOL`
    *   `KAFKA_SASL_MECHANISM`
    *   `KAFKA_SASL_USERNAME`
    *   `KAFKA_SASL_PASSWORD`
    *   `KAFKA_INPUT_TOPIC`
    *   `KAFKA_SUMMARY_TOPIC`

## Usage

1.  **Build the Docker image:**

    ```bash
    docker build -t stock-consumer . --file stock_consumer/Dockerfile
    ```

2.  **Run the Docker container:**

    ```bash
    docker run -d --name stock-consumer --env-file .env stock-consumer
    ```

## Notes

*   The market classification is based on moving average, volatility, derivative of volatility, and rolling returns.
*   The classification logic can be adjusted in `consumer.py` as needed.
*   Ensure the Kafka topics (`stock_input`, `sector_summary`) are
    created before running the consumer.