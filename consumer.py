import json
import logging
import os
import time
from datetime import datetime

import pandas as pd
from kafka import KafkaConsumer, KafkaProducer

# Logging Configuration

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s'
)

# Kafka Consumer Configuration

consumer = KafkaConsumer(

    'orders-topic',

    bootstrap_servers='localhost:9092',

    auto_offset_reset='latest',

    enable_auto_commit=False,

    group_id='retail-consumer-group',

    value_deserializer=lambda x: json.loads(
        x.decode('utf-8')
    ),

    max_poll_records=100,

    session_timeout_ms=30000,

    consumer_timeout_ms=1000
)

# DLQ Producer Configuration

dlq_producer = KafkaProducer(

    bootstrap_servers='localhost:9092',

    value_serializer=lambda v: json.dumps(v).encode('utf-8'),

    retries=5,

    acks='all'
)

logging.info(
    "Enterprise Kafka Consumer Started"
)

# OneLake Bronze Path

BASE_PATH = r"C:\kafka-poc\bronze"

# Enterprise Micro-Batch Configuration

BATCH_SIZE = 50

FLUSH_INTERVAL_SECONDS = 300

event_buffer = []

last_flush_time = time.time()

logging.info(
    f"Batch Size : {BATCH_SIZE}"
)

logging.info(
    f"Flush Interval : "
    f"{FLUSH_INTERVAL_SECONDS} seconds"
)

# Valid Payment Types

VALID_PAYMENT_TYPES = {
    'CARD',
    'UPI',
    'CASH',
    'APPLE_PAY'
}

# Function To Write Bronze Batch

def write_bronze_batch(events):

    if not events:
        return

    current_time = datetime.now()

    year = current_time.strftime("%Y")
    month = current_time.strftime("%m")
    day = current_time.strftime("%d")
    hour = current_time.strftime("%H")

        # Partitioned Path
    
    partition_path = (

        f"{BASE_PATH}/"
        f"year={year}/"
        f"month={month}/"
        f"day={day}/"
        f"hour={hour}"
    )

    os.makedirs(
        partition_path,
        exist_ok=True
    )

        # Create DataFrame
    
    df = pd.DataFrame(events)

        # Batch File Name
    
    timestamp = current_time.strftime(
        "%Y%m%d_%H%M%S"
    )

    file_path = (

        f"{partition_path}/"
        f"retail_batch_{timestamp}.parquet"
    )

        # Write Parquet
    
    df.to_parquet(

        file_path,

        index=False,

        compression='snappy'
    )

    logging.info(
        f"Bronze Batch Written : "
        f"{file_path}"
    )

    logging.info(
        f"Batch Record Count : "
        f"{len(events)}"
    )

# Main Streaming Loop

while True:

    try:

                # Poll Kafka Messages
        
        message_batch = consumer.poll(
            timeout_ms=1000
        )

                # Process Messages
        
        for tp, messages in message_batch.items():

            for message in messages:

                data = message.value

                transaction_id = data.get(
                    'transaction_id'
                )

                amount = data.get(
                    'total_amount'
                )

                                # Required Field Validation
                
                required_fields = [

                    'transaction_id',
                    'store_id',
                    'product_id',
                    'product_name',
                    'category',
                    'quantity',
                    'unit_price',
                    'total_amount',
                    'payment_type',
                    'customer_segment',
                    'sales_channel',
                    'city',
                    'state',
                    'transaction_time'
                ]

                missing_fields = [

                    field for field in required_fields

                    if field not in data
                ]

                if missing_fields:

                    logging.error(
                        f"Missing Fields : "
                        f"{missing_fields}"
                    )

                    dlq_producer.send(
                        'orders-dlq',
                        value=data
                    )

                    continue

                                # Business Validation
                
                if (
                    data['payment_type']
                    not in VALID_PAYMENT_TYPES
                ):

                    logging.error(
                        f"Invalid Payment Type : "
                        f"{transaction_id}"
                    )

                    dlq_producer.send(
                        'orders-dlq',
                        value=data
                    )

                    continue

                if data['quantity'] <= 0:

                    logging.error(
                        f"Invalid Quantity : "
                        f"{transaction_id}"
                    )

                    dlq_producer.send(
                        'orders-dlq',
                        value=data
                    )

                    continue

                if amount <= 0:

                    logging.error(
                        f"Invalid Amount : "
                        f"{transaction_id}"
                    )

                    dlq_producer.send(
                        'orders-dlq',
                        value=data
                    )

                    continue

                                # High Value Alert
                
                if amount > 400:

                    logging.warning(
                        f"HIGH VALUE TRANSACTION ALERT : "
                        f"{transaction_id} | "
                        f"Amount : {amount}"
                    )

                                # Processing Log
                
                logging.info(
                    f"Processed Transaction : "
                    f"{transaction_id} | "
                    f"Store : {data['store_id']} | "
                    f"Amount : {amount}"
                )

                                # Add Event To Buffer
                
                event_buffer.append(data)

                # Trigger 1 -> Batch Size Reached
        
        current_time = time.time()

        if len(event_buffer) >= BATCH_SIZE:

            logging.info(
                "Batch Size Triggered"
            )

            write_bronze_batch(
                event_buffer
            )

                        # Commit Offsets ONLY After Successful Write
            
            consumer.commit()

            logging.info(
                "Kafka Offsets Committed"
            )

            event_buffer.clear()

            last_flush_time = current_time

                # Trigger 2 -> Time Window Reached
        
        elif (
            len(event_buffer) > 0
            and
            current_time - last_flush_time
            >= FLUSH_INTERVAL_SECONDS
        ):

            logging.info(
                "Time Window Triggered"
            )

            write_bronze_batch(
                event_buffer
            )

                        # Commit Offsets ONLY After Successful Write
            
            consumer.commit()

            logging.info(
                "Kafka Offsets Committed"
            )

            event_buffer.clear()

            last_flush_time = current_time

    except Exception as ex:

        logging.error(
            f"Consumer Error : {ex}"
        )