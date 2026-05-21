package com.chat.distributedchat;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import com.fasterxml.jackson.databind.ObjectMapper;

public class KafkaConsumerService implements Runnable {

    private static final String BOOTSTRAP_SERVERS  = "localhost:9092,localhost:9093";
    private static final String TOPIC_MESSAGES     = "chat-messages";
    private static final String TOPIC_EVENTS       = "chat-events";
    private static final String GROUP_ID           = "chat-gui-consumers";

    private final KafkaConsumer<String, String> kafkaConsumer;
    private final ObjectMapper                  objectMapper = new ObjectMapper();
    private final List<Consumer<ChatMessage>>   listeners    = new CopyOnWriteArrayList<>();
    private volatile boolean                    running      = true;
    private final boolean                       fromBeginning;
    private final String                        filterRoom;   // null = toate rooms

    /**
     * @param fromBeginning true = replay istoricul complet de la offset 0
     * @param filterRoom    null = toate rooms, altfel filtrare locala dupa room
     */
    public KafkaConsumerService(boolean fromBeginning, String filterRoom) {
        this.fromBeginning = fromBeginning;
        this.filterRoom    = filterRoom;
        this.kafkaConsumer = buildConsumer();
    }

    private KafkaConsumer<String, String> buildConsumer() {
        Properties props = new Properties();

        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,  BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,           GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                  fromBeginning ? "earliest" : "latest");

        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG,          "10000");
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG,       "3000");
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG,       "30000");

        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG,  "1");

        KafkaConsumer<String, String> consumer =
            new KafkaConsumer<>(props);

        consumer.subscribe(Arrays.asList(TOPIC_MESSAGES, TOPIC_EVENTS),
            new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    System.out.println("[Consumer] Partitions revoked (rebalance): " + partitions);
                    try { consumer.commitSync(); } catch (Exception ignored) {}
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    System.out.println("[Consumer] Partitions assigned: " + partitions);
                    if (fromBeginning) {
                        consumer.seekToBeginning(partitions);
                        System.out.println("[Consumer] Seeking to beginning (history replay)...");
                    }
                }
            });

        return consumer;
    }

    @Override
    public void run() {
        System.out.println("[Consumer] Started. Group: " + GROUP_ID +
                           " | History replay: " + fromBeginning);
        try {
            while (running) {
                ConsumerRecords<String, String> records =
                    kafkaConsumer.poll(Duration.ofMillis(300));

                for (ConsumerRecord<String, String> record : records) {
                    processRecord(record);
                }

                if (!records.isEmpty()) {
                    kafkaConsumer.commitAsync((offsets, exception) -> {
                        if (exception != null) {
                            System.err.println("[Consumer] Commit failed: " + exception.getMessage());
                        }
                    });
                }
            }
        } catch (WakeupException e) {
            if (running) throw e;
        } catch (Exception e) {
            System.err.println("[Consumer] Error: " + e.getMessage());
            e.printStackTrace();
        } finally {
            try {
                kafkaConsumer.commitSync();
            } finally {
                kafkaConsumer.close();
                System.out.println("[Consumer] Closed.");
            }
        }
    }

    private void processRecord(ConsumerRecord<String, String> record) {
        try {
            ChatMessage msg = objectMapper.readValue(record.value(), ChatMessage.class);

            // Filtrare locală după room (dacă e specificat)
            if (filterRoom != null && msg.room != null &&
                !msg.room.equals(filterRoom) && !msg.isEvent()) {
                return;
            }

            // Notifică toți listenerii (UI thread, etc.)
            for (Consumer<ChatMessage> listener : listeners) {
                listener.accept(msg);
            }

        } catch (Exception e) {
            System.err.println("[Consumer] Failed to parse record at offset "
                               + record.offset() + ": " + e.getMessage());
        }
    }

    public void addListener(Consumer<ChatMessage> listener) {
        listeners.add(listener);
    }

    public void shutdown() {
        running = false;
        kafkaConsumer.wakeup();
    }

    public Map<String, Object> getConsumerInfo() {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("group_id",       GROUP_ID);
        info.put("bootstrap",      BOOTSTRAP_SERVERS);
        info.put("from_beginning", fromBeginning);
        info.put("filter_room",    filterRoom != null ? filterRoom : "ALL");
        return info;
    }
}

