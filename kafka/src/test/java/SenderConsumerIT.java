import io.github.wooenrico.kafka.consumer.DefaultKafkaConsumer;
import io.github.wooenrico.kafka.consumer.DefaultKafkaReceiver;
import io.github.wooenrico.kafka.consumer.DefaultSinksKafkaConsumer;
import io.github.wooenrico.kafka.sender.DefaultKafkaProducer;
import io.github.wooenrico.kafka.sender.DefaultReactorKafkaSender;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.kafka.sender.SenderRecord;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public class SenderConsumerIT extends AbstractKafkaContainerTest {
    private static final Logger log = LoggerFactory.getLogger(SenderConsumerIT.class);
    private static final String TOPIC = "test-topic";
    private static final int MESSAGE_COUNT = 10000;

    @Test
    void testReactorSenderAndConsumer() throws Exception {
        CountDownLatch sendLatch = new CountDownLatch(MESSAGE_COUNT);
        CountDownLatch receiveLatch = new CountDownLatch(MESSAGE_COUNT);

        // Configure consumer
        consumerProperties.setTopic(Collections.singletonList(TOPIC));

        // Set up receiver
        try (DefaultKafkaReceiver receiver = new DefaultKafkaReceiver("test-receiver", consumerProperties,
                record -> {
                    log.info("Received: {}", record.value());
                    receiveLatch.countDown();
                    return Mono.empty();
                })) {

            // Set up sender
            try (DefaultReactorKafkaSender sender = new DefaultReactorKafkaSender(senderProperties)) {
                Scheduler senderScheduler = Schedulers.newParallel("sender", Runtime.getRuntime().availableProcessors());
                try {
                    // Send messages
                    Flux.range(0, MESSAGE_COUNT)
                            .flatMap(i -> Mono.defer(() -> sender.send(TOPIC, String.valueOf(i)))
                                    .doOnNext(metadata -> {
                                        log.info("Sent message to {}", metadata.topic());
                                        sendLatch.countDown();
                                    })
                                    .doOnError(e -> {
                                        log.error("Send failed", e);
                                        fail("Send failed: " + e.getMessage());
                                    })
                                    .subscribeOn(senderScheduler))
                            .subscribe();

                    // Wait for all operations to complete
                    assertTrue(sendLatch.await(30, TimeUnit.SECONDS), "Timeout waiting for sends");
                    assertTrue(receiveLatch.await(30, TimeUnit.SECONDS), "Timeout waiting for receives");
                } finally {
                    senderScheduler.dispose();
                }
            }
        }
    }

    @Test
    void testReactorSenderAndConsumer2() throws Exception {
        CountDownLatch sendLatch = new CountDownLatch(MESSAGE_COUNT);
        CountDownLatch receiveLatch = new CountDownLatch(MESSAGE_COUNT);

        // Configure consumer
        consumerProperties.setTopic(Collections.singletonList(TOPIC));

        // Set up receiver
        try (DefaultSinksKafkaConsumer receiver = new DefaultSinksKafkaConsumer("test-sinks", consumerProperties,
                record -> {
                    log.info("Received: {}", record.value());
                    receiveLatch.countDown();
                    return Mono.empty();
                })) {

            // Set up sender
            try (DefaultReactorKafkaSender sender = new DefaultReactorKafkaSender(senderProperties)) {
                Scheduler senderScheduler = Schedulers.newParallel("sender", Runtime.getRuntime().availableProcessors());
                try {
                    // Send messages
                    Flux.range(0, MESSAGE_COUNT)
                            .flatMap(i -> Mono.defer(() -> sender.send(TOPIC, String.valueOf(i)))
                                    .doOnNext(metadata -> sendLatch.countDown())
                                    .doOnError(e -> {
                                        log.error("Send failed", e);
                                        fail("Send failed: " + e.getMessage());
                                    })
                                    .subscribeOn(senderScheduler))
                            .subscribe();

                    // Wait for all operations to complete
                    assertTrue(sendLatch.await(30, TimeUnit.SECONDS), "Timeout waiting for sends");
                    assertTrue(receiveLatch.await(30, TimeUnit.SECONDS), "Timeout waiting for receives");
                } finally {
                    senderScheduler.dispose();
                }
            }
        }
    }

    @Test
    void testReactorSenderPublisherAndConsumer() throws Exception {
        int count = 1000;
        CountDownLatch sendLatch = new CountDownLatch(count);
        CountDownLatch receiveLatch = new CountDownLatch(count);
        String topic = "test-publisher-topic";

        consumerProperties.setTopic(Collections.singletonList(topic));

        try (DefaultKafkaReceiver receiver = new DefaultKafkaReceiver("test-publisher-receiver", consumerProperties,
                record -> {
                    receiveLatch.countDown();
                    return Mono.empty();
                })) {

            try (DefaultReactorKafkaSender sender = new DefaultReactorKafkaSender(senderProperties)) {
                Flux<SenderRecord<String, String, Integer>> records = Flux.range(0, count)
                        .map(i -> SenderRecord.create(new ProducerRecord<>(topic, String.valueOf(i)), i));

                sender.send(records)
                        .doOnNext(result -> {
                            if (result.exception() != null) {
                                log.error("Send failed for {}", result.correlationMetadata(), result.exception());
                                fail("Send failed: " + result.exception().getMessage());
                            } else {
                                sendLatch.countDown();
                            }
                        })
                        .subscribe();

                assertTrue(sendLatch.await(30, TimeUnit.SECONDS), "Timeout waiting for sends");
                assertTrue(receiveLatch.await(30, TimeUnit.SECONDS), "Timeout waiting for receives");
            }
        }
    }

    @Test
    void testTraditionalSenderAndConsumer() throws Exception {
        CountDownLatch sendLatch = new CountDownLatch(MESSAGE_COUNT);
        CountDownLatch receiveLatch = new CountDownLatch(MESSAGE_COUNT);

        // Configure consumer
        consumerProperties.setTopic(Collections.singletonList(TOPIC));

        // Set up consumer
        try (DefaultKafkaConsumer consumer = new DefaultKafkaConsumer("test-consumer",
                consumerProperties,
                record -> {
                    log.info("Received: {}", record.value());
                    receiveLatch.countDown();
                })) {

            // Set up producer
            try (DefaultKafkaProducer producer = new DefaultKafkaProducer(senderProperties)) {
                // Send messages
                for (int i = 0; i < MESSAGE_COUNT; i++) {
                    producer.send(TOPIC, String.valueOf(i), (metadata, exception) -> {
                        if (exception != null) {
                            log.error("Send failed", exception);
                            fail("Send failed: " + exception.getMessage());
                        } else {
                            log.info("Sent message to {}", metadata.topic());
                            sendLatch.countDown();
                        }
                    });
                }

                // Wait for all operations to complete
                assertTrue(sendLatch.await(30, TimeUnit.SECONDS), "Timeout waiting for sends");
                assertTrue(receiveLatch.await(30, TimeUnit.SECONDS), "Timeout waiting for receives");
            }
        }
    }
}
