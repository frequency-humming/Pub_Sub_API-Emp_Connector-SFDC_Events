package config;

import org.apache.commons.configuration.ConfigurationException;
import org.apache.commons.configuration.PropertiesConfiguration;
import java.io.IOException;
import java.io.InputStream;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaConfiguration {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConfiguration.class);

    public static Map<String,String> getKafkaProperties() {
        Map<String,String> kafkaList = new HashMap<>();

        try {
            PropertiesConfiguration config = new PropertiesConfiguration();
            InputStream inputStream = KafkaConfiguration.class.getClassLoader()
                    .getResourceAsStream("application.properties");

            if (inputStream == null) {
                logger.warn("empty configuration kafka");
                return kafkaList;
            }

            config.load(inputStream);
            inputStream.close();

            kafkaList.put("broker",config.getString("kafka.brokers"));
            kafkaList.put("client",config.getString("kafka.client.id"));
            kafkaList.put("topicLog",config.getString("kafka.topic.log"));
            kafkaList.put("topicEvent",config.getString("kafka.topic.event"));
            kafkaList.put("service",config.getString("kafka.service.name"));
            kafkaList.put("retries",config.getString("kafka.retries"));
            kafkaList.put("backoff",config.getString("kafka.retry.backoff.ms"));
            kafkaList.put("timeout",config.getString("kafka.request.timeout.ms"));
            kafkaList.put("connectionTimeout",config.getString("kafka.connection.timeout.ms"));

        } catch (ConfigurationException | IOException e) {
            logger.warn("configuration error",e);
            return kafkaList;
        }

        return kafkaList;
    }
}