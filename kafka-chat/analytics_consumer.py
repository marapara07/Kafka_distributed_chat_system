from confluent_kafka import Consumer
import json
import time
from collections import Counter

conf = {
    "bootstrap.servers": "localhost:9092,localhost:9093",
    "group.id": "analytics-consumer",
    "auto.offset.reset": "latest",
}

consumer = Consumer(conf)
consumer.subscribe(["chat-messages"])

print(" Analytics consumer started...\n")

#METRICS 
start_time = time.time()
message_count = 0

last_message_time = time.time()
downtime_start = None

last_offset = None

user_counter = Counter()


try:
    while True:
        msg = consumer.poll(1.0)
        current_time = time.time()

        if msg is None:
            if downtime_start is None:
                downtime_start = current_time
                print("No messages... possible broker issue")
            continue

        if msg.error():
            print(f" Kafka error: {msg.error()}")
            continue

        if downtime_start is not None:
            downtime = current_time - downtime_start
            print(f" Recovery time: {downtime:.2f} seconds\n")
            downtime_start = None

        try:
            data = json.loads(msg.value().decode("utf-8"))
        except:
            continue

        user = data.get("user", "unknown")

        user_counter[user] += 1

        if last_offset is not None:
            if msg.offset() != last_offset + 1:
                print(f" OFFSET GAP detected! ({last_offset} → {msg.offset()})")

        last_offset = msg.offset()

        #THROUGHPUT
        message_count += 1
        elapsed = current_time - start_time

        if elapsed >= 1:
            throughput = message_count / elapsed
            print(f" Throughput: {throughput:.2f} msg/sec")

            top_users = user_counter.most_common(3)
            print(f" Top users: {top_users}\n")

            message_count = 0
            start_time = current_time

        last_message_time = current_time

except KeyboardInterrupt:
    print("\n Stopping analytics consumer...")

finally:
    consumer.close()