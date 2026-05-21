import json
import uuid
import time
import random
from datetime import datetime, timezone
from confluent_kafka import Producer

#config
BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093"

TOPIC_MESSAGES = "chat-messages"
TOPIC_EVENTS   = "chat-events"

ROOMS = ["general", "tech", "random", "announcements"]

#producer
conf = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "acks": "all",
    "retries": 3,
    "linger.ms": 5,
    "compression.type": "snappy",
}

producer = Producer(conf)


def delivery_report(err, msg):
    if err:
        print(f"✗ {err}")
    else:
        print(f" [{msg.topic()}] p{msg.partition()} offset={msg.offset()}")


#send message
def send_message(user, room, text):
    payload = {
        "message_id": str(uuid.uuid4()),
        "user": user,
        "room": room,
        "text": text,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    producer.produce(
        topic=TOPIC_MESSAGES,
        key=room,
        value=json.dumps(payload).encode("utf-8"),
        callback=delivery_report,
    )

    producer.poll(0)


#send event
def send_event(user, room, event_type):
    payload = {
        "event_id": str(uuid.uuid4()),
        "type": event_type, 
        "user": user,
        "room": room,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    producer.produce(
        topic=TOPIC_EVENTS,
        key=room,
        value=json.dumps(payload).encode("utf-8"),
        callback=delivery_report,
    )

    producer.poll(0)


# simulate typing delay
def typing_delay(text):
    base = len(text) * 0.015
    jitter = random.uniform(0.3, 1.2)
    return min(base * jitter, 2.0)


# run chat from dataset
def run_chat_from_dataset():
    print("\nREAL DATASET MODE STARTED\n")

    active_users = {}

    try:
        with open("#ubuntu.txt", encoding="utf-8") as f:
            lines = f.readlines()

        for line in lines:
            line = line.strip()

            if not line:
                continue

            #  JOIN / LEAVE (nickname change)
            if line.startswith("==="):
                if "is now known as" in line:
                    try:
                        parts = line.replace("===", "").strip().split(" is now known as ")
                        old_user = parts[0].strip()
                        new_user = parts[1].strip()

                        room = random.choice(ROOMS)

                        send_event(old_user, room, "leave")
                        send_event(new_user, room, "join")

                        active_users[new_user] = room

                        time.sleep(0.1)
                    except:
                        continue
                continue

            # MESAJ NORMAL
            try:
                if line.startswith("[") and ">" in line:
                    rest = line.split("] ")[1]

                    user = rest.split(">")[0].replace("<", "").strip()
                    text = rest.split(">")[1].strip()

                    if not text:
                        continue

                    if user not in active_users:
                        room = random.choice(ROOMS)
                        active_users[user] = room
                        send_event(user, room, "join")
                    else:
                        room = active_users[user]

                    send_message(user, room, text)

                    time.sleep(typing_delay(text))

                    if random.random() < 0.03:
                        new_room = random.choice(ROOMS)
                        old_room = active_users[user]

                        if new_room != old_room:
                            send_event(user, old_room, "leave")
                            send_event(user, new_room, "join")
                            active_users[user] = new_room

                else:
                    continue

            except:
                continue

        print("\nClosing chat...\n")
        for user, room in active_users.items():
            send_event(user, room, "leave")

        producer.flush()
        print("\nDATASET FINISHED\n")

    except FileNotFoundError:
        print("#ubuntu.txt nu există!")



def main():
    run_chat_from_dataset()


if __name__ == "__main__":
    main()