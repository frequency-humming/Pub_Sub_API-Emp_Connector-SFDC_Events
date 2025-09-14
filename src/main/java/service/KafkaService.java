package service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.Future;

public class KafkaService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaService.class);
    private static final String VERSION = "1.5.0";
    private static final Map<String, String> kafkaConfig = config.KafkaConfiguration.getKafkaProperties();
    private static Producer<String, String> producer;
    private static final ObjectMapper objectMapper = new ObjectMapper();

    static {
        try {
            Properties props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaConfig.get("broker"));
            props.put(ProducerConfig.CLIENT_ID_CONFIG, kafkaConfig.get("client"));
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

            // Parse numeric configurations from strings
            props.put(ProducerConfig.RETRIES_CONFIG, Integer.parseInt(kafkaConfig.get("retries")));
            props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, Long.parseLong(kafkaConfig.get("backoff")));
            props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Integer.parseInt(kafkaConfig.get("timeout")));
            props.put(ProducerConfig.CONNECTIONS_MAX_IDLE_MS_CONFIG, Long.parseLong(kafkaConfig.get("connectionTimeout")));

            // Performance and reliability settings
            props.put(ProducerConfig.ACKS_CONFIG, "1");
            props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
            props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
            props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);

            producer = new KafkaProducer<>(props);

        } catch (Exception e) {
            throw new RuntimeException("Kafka producer initialization failed", e);
        }
    }

    /**
     * Sends a log message to Kafka
     * @param level the level for the event
     * @param name The log input string
     */
    public void sendLogMessage(String level,String name, Map<String, String> rec, String topic) {
        if (name == null || name.trim().isEmpty()) {
            return;
        }

        Map<String,String> processedEvents = new HashMap<>();

        if(Objects.equals("LightningUriEventStream",name)){

            processedEvents.put("OsName",rec.get("OsName"));
            processedEvents.put("OsVersion",rec.get("OsVersion"));
            processedEvents.put("QueriedEntities",rec.get("QueriedEntities"));
            processedEvents.put("RecordId",rec.get("RecordId"));
            processedEvents.put("UserId",rec.get("UserId"));

        }else if(Objects.equals("GuestUserAnomalyEvent", name)){

            processedEvents.put("RequestedEntities", rec.get("RequestedEntities"));
            processedEvents.put("SoqlCommands", rec.get("SoqlCommands"));
            processedEvents.put("SourceIp", rec.get("SourceIp"));
            processedEvents.put("Summary", rec.get("Summary"));
            processedEvents.put("UserAgent", rec.get("UserAgent"));

        } else if(Objects.equals("ApiAnomalyEvent", name)){

            processedEvents.put("Operation", rec.get("UserId"));
            processedEvents.put("QueriedEntities", rec.get("QueriedEntities"));
            processedEvents.put("RowsProcessed", rec.get("RowsProcessed"));
            processedEvents.put("Summary", rec.get("Summary"));
            processedEvents.put("Uri", rec.get("Uri"));

        }else{
            processedEvents = rec;
        }

        try {
            LogEntry logEntry = new LogEntry(level.toUpperCase(), name, processedEvents);
            String jsonValue = objectMapper.writeValueAsString(logEntry.toMap());
            String key = kafkaConfig.get("service") + "-" + logEntry.getLevel();
            int partition = getPartition(logEntry.getLevel());

            ProducerRecord<String, String> record = new ProducerRecord<>(
                    kafkaConfig.get(topic),
                    partition,
                    System.currentTimeMillis(),
                    key,
                    jsonValue
            );
            // Send asynchronously with callback
            Future<RecordMetadata> future = producer.send(record, new LogCallback(logEntry.getLevel(), logEntry.getMessage()));


        } catch (Exception e) {
            logger.warn("Send log message - error",e);
        }
    }
    /**
     * Determines partition based on log level (errors go to partition 0, others to partition 1).
     */
    private int getPartition(String level) {
        return "ERROR".equalsIgnoreCase(level) ? 0 : 1;
    }

    public static void shutdown() {
        try {
            if (producer != null) {
                producer.flush();
                producer.close();
            }
        } catch (Exception e) {
            logger.warn("shutdown error ",e);
        }
    }

    /**
     * Callback for handling Kafka send results.
     */
    private static class LogCallback implements Callback {
        private final String level;
        private final String message;

        public LogCallback(String level, String message) {
            this.level = level;
            this.message = message;
        }

        @Override
        public void onCompletion(RecordMetadata metadata, Exception exception) {
            if (exception != null) {
                logger.warn("on completion - kafka error ",exception);
            } else {
                logger.warn("on completion - kafka no error");
            }
        }
    }

    /**
     * Inner class representing a structured log entry.
     */
    private static class LogEntry {
        private final String timestamp;
        private final String level;
        private final String service;
        private final String message;
        private final String requestId;
        private final Map<String, String> metadata;
        private final Map<String, String> event;

        public LogEntry(String level, String name, Map<String, String> rec) {
            this.timestamp = Instant.now().toString();
            this.level = level;
            this.service = kafkaConfig.get("service");
            this.message = name;
            this.requestId = "req-" + System.currentTimeMillis();
            this.metadata = new HashMap<>();
            this.event = new HashMap<>(rec);
            this.metadata.put("source", "java-salesforce-subscriber");
            this.metadata.put("version", VERSION);
        }

        public Map<String, Object> toMap() {
            Map<String, Object> map = new HashMap<>();
            map.put("timestamp", timestamp);
            map.put("level", level);
            map.put("service", service);
            map.put("message", message);
            map.put("requestId", requestId);
            map.put("metadata", metadata);
            map.put("event", event);
            return map;
        }

        // Getters
        public String getLevel() { return level; }
        public String getMessage() { return message; }
    }
}