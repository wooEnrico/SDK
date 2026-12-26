package io.github.wooenrico.kafka.sender;

import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class DefaultReactorKafkaSender extends ProducerRecordReactorKafkaSender<String, String> {

    public DefaultReactorKafkaSender(Properties properties) {
        super(properties, new StringSerializer(), new StringSerializer());
    }
}
