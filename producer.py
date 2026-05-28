import psycopg2
import json
import time
import logging
import os

from dotenv import load_dotenv

from kafka import KafkaProducer
from kafka.errors import KafkaError

# Load Environment Variables

load_dotenv()

# Logging Configuration

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s'
)

# PostgreSQL Connection

conn = psycopg2.connect(

    host=os.getenv("POSTGRES_HOST"),

    database=os.getenv("POSTGRES_DB"),

    user=os.getenv("POSTGRES_USER"),

    password=os.getenv("POSTGRES_PASSWORD")
)

cursor = conn.cursor()

logging.info(
    "Connected to PostgreSQL"
)

# Kafka Producer Configuration

producer = KafkaProducer(

    bootstrap_servers='localhost:9092',

    # JSON Serializer
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),

    # Reliability Settings
    acks='all',
    retries=5,
    retry_backoff_ms=3000,

    # Performance Settings
    linger_ms=10,
    batch_size=16384,

    # Compression
    compression_type='gzip',

    # Idempotency
    enable_idempotence=True,

    # Timeout
    request_timeout_ms=30000
)

logging.info(
    "Kafka Producer Initialized"
)

# Historical Replay Configuration

REPLAY_HISTORICAL_DATA = False

# Last Processed Transaction Logic

if REPLAY_HISTORICAL_DATA:

    logging.info(
        "Running Historical Replay Mode"
    )

    last_transaction_id = 0

else:

    cursor.execute("""

        SELECT COALESCE(
            MAX(transaction_id),
            0
        )
        FROM retail_sales

    """)

    last_transaction_id = cursor.fetchone()[0]

    logging.info(
        f"Starting Streaming Mode "
        f"from transaction_id : "
        f"{last_transaction_id}"
    )

logging.info(
    "Starting Near Real-Time Retail Streaming..."
)

# Continuous Polling Loop

while True:

    try:

                # Fetch Only New Transactions
        
        cursor.execute(f"""

            SELECT *
            FROM retail_sales
            WHERE transaction_id > {last_transaction_id}
            ORDER BY transaction_id

        """)

        rows = cursor.fetchall()

                # Process New Rows
        
        for row in rows:

            data = {

                "transaction_id": row[0],
                "store_id": row[1],
                "product_id": row[2],
                "product_name": row[3],
                "category": row[4],
                "quantity": row[5],
                "unit_price": float(row[6]),
                "total_amount": float(row[7]),
                "payment_type": row[8],
                "customer_segment": row[9],
                "sales_channel": row[10],
                "city": row[11],
                "state": row[12],
                "transaction_time": str(row[13])
            }

            try:

                                # Send To Kafka
                
                future = producer.send(

                    'orders-topic',

                    key=str(row[0]).encode('utf-8'),

                    value=data
                )

                                # Wait For Kafka Acknowledgment
                
                metadata = future.get(timeout=10)

                logging.info(

                    f"Streamed Transaction "
                    f"{row[0]} "
                    f"to partition "
                    f"{metadata.partition}"
                )

                                # Update Latest Processed Transaction
                
                last_transaction_id = row[0]

            except KafkaError as e:

                logging.error(
                    f"Failed Transaction "
                    f"{row[0]} : {e}"
                )

                # Flush Kafka Producer Buffer
        
        producer.flush()

                # Poll Every 5 Seconds
        
        time.sleep(5)

    except Exception as ex:

        logging.error(
            f"Unexpected Error : {ex}"
        )