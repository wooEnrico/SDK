import io.github.wooenrico.kafka.sender.DefaultKafkaProducer;
import io.github.wooenrico.kafka.sender.DefaultReactorKafkaSender;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.Ignore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class TestSender {
    private static final Logger log = LoggerFactory.getLogger(TestSender.class);

    public static final Properties LOCAL_SENDER = new Properties() {
        {
            put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        }
    };

    @Ignore
    @org.junit.Test
    public void testReactorSender() throws Exception {
        int count = 100;
        CountDownLatch countDownLatch = new CountDownLatch(count);

        Scheduler senderScheduler = Schedulers.newParallel("sender", Runtime.getRuntime().availableProcessors());
        try (DefaultReactorKafkaSender reactorKafkaSender = new DefaultReactorKafkaSender(LOCAL_SENDER)) {
            Flux.range(0, count)
                    .flatMap(integer -> Mono.defer(() -> reactorKafkaSender.send("test", integer.toString()))
                            .doOnNext(metadata -> {
                                countDownLatch.countDown();
                                log.info("send complete {}", metadata);
                            })
                            .doOnError(throwable -> {
                                countDownLatch.countDown();
                                log.error("send error {}", integer, throwable);
                            })
                            .subscribeOn(senderScheduler))
                    .subscribe();

            countDownLatch.await();
        } finally {
            senderScheduler.dispose();
        }
    }

    @Ignore
    @org.junit.Test
    public void testSender() {
        try (DefaultKafkaProducer kafkaProducer = new DefaultKafkaProducer(LOCAL_SENDER)) {
            for (int i = 0; i < 100; i++) {
                kafkaProducer.send("test", i + "", (metadata, exception) -> {
                    if (exception != null) {
                        log.error("send error", exception);
                    } else {
                        log.info("send complete {}", metadata);
                    }
                });
            }
        } catch (Exception e) {
            log.error("send error", e);
        }
    }
}
