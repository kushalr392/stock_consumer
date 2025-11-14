# Kafka Consumer for Stock Analysis

This application consumes stock data from a Kafka topic, performs real-time calculations,
detects anomalies, and publishes alerts and sector summaries to other Kafka topics.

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
    *   `KAFKA_ALERTS_TOPIC`
    *   `KAFKA_SUMMARY_TOPIC`

## Usage

1.  **Build the Docker image:**

    ```bash
    docker build -t stock-consumer .
    ```

2.  **Run the Docker container:**

    ```bash
    docker run -d --name stock-consumer --env-file .env stock-consumer
    ```

## Notes

*   The `sector` field in `consumer.py` is a placeholder. You need to implement
    actual logic to determine the sector of a stock.
*   The anomaly detection logic is based on a simple volume threshold. Adjust
    the `volume_threshold` in `consumer.py` as needed.
*   The moving average and volatility windows are set to 5 and 10, respectively.
    Adjust these values in `consumer.py` as needed.
*   Ensure the Kafka topics (`stock_input`, `stock_alerts`, `sector_summary`) are
    created before running the consumer.
