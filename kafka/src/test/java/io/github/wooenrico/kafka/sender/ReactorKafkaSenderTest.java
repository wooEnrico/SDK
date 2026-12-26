package io.github.wooenrico.kafka.sender;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.SenderRecord;
import reactor.kafka.sender.SenderResult;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ReactorKafkaSenderTest {

    private static class TestReactorKafkaSender extends ProducerRecordReactorKafkaSender<String, String> {
        TestReactorKafkaSender(Properties properties, MockProducer<String, String> mockProducer) {
            super(properties, new StringSerializer(), new StringSerializer(),
                    new KafkaProducer<>(properties, new StringSerializer(), new StringSerializer(), mockProducer));
        }
    }

    private Properties defaultProperties() {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", "localhost:9092");
        return properties;
    }

    private MockProducer<String, String> newMockProducer(boolean autoComplete) {
        return new MockProducer<>(autoComplete, new StringSerializer(), new StringSerializer());
    }

    @Test
    void sendIsLazyAndPreservesAllRecordFields() {
        MockProducer<String, String> mockProducer = newMockProducer(true);
        try (TestReactorKafkaSender sender = new TestReactorKafkaSender(defaultProperties(), mockProducer)) {
            Mono<RecordMetadata> lazyMono = sender.send("topic-1", "v1");
            assertTrue(mockProducer.history().isEmpty(), "send should be lazy until subscribed");

            RecordMetadata m1 = lazyMono.block(Duration.ofSeconds(5));
            RecordMetadata m2 = sender.send("topic-2", "k2", "v2").block(Duration.ofSeconds(5));
            RecordMetadata m3 = sender.send("topic-3", 1, "k3", "v3").block(Duration.ofSeconds(5));
            RecordMetadata m4 = sender.send("topic-4", 2, 123456L, "k4", "v4").block(Duration.ofSeconds(5));

            assertNotNull(m1);
            assertEquals("topic-1", m1.topic());
            assertNotNull(m2);
            assertEquals("topic-2", m2.topic());
            assertNotNull(m3);
            assertEquals("topic-3", m3.topic());
            assertNotNull(m4);
            assertEquals("topic-4", m4.topic());

            List<ProducerRecord<String, String>> history = mockProducer.history();
            assertEquals(4, history.size());

            assertEquals("topic-1", history.get(0).topic());
            assertNull(history.get(0).key());
            assertEquals("v1", history.get(0).value());

            assertEquals("topic-2", history.get(1).topic());
            assertEquals("k2", history.get(1).key());
            assertEquals("v2", history.get(1).value());

            assertEquals("topic-3", history.get(2).topic());
            assertEquals(1, history.get(2).partition());
            assertEquals("k3", history.get(2).key());
            assertEquals("v3", history.get(2).value());

            assertEquals("topic-4", history.get(3).topic());
            assertEquals(2, history.get(3).partition());
            assertEquals(123456L, history.get(3).timestamp());
            assertEquals("k4", history.get(3).key());
            assertEquals("v4", history.get(3).value());
        }
    }

    @Test
    void sendPropagatesAsyncBrokerException() throws InterruptedException {
        MockProducer<String, String> mockProducer = newMockProducer(false);
        try (TestReactorKafkaSender sender = new TestReactorKafkaSender(defaultProperties(), mockProducer)) {
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Throwable> errorRef = new AtomicReference<>();

            sender.send("topic-err", "payload")
                    .subscribe(
                            metadata -> fail("Expected error instead of metadata"),
                            err -> {
                                errorRef.set(err);
                                latch.countDown();
                            }
                    );

            assertEquals(1, mockProducer.history().size());
            RuntimeException brokerError = new RuntimeException("broker down");
            assertTrue(mockProducer.errorNext(brokerError));

            assertTrue(latch.await(5, TimeUnit.SECONDS));
            assertSame(brokerError, errorRef.get());
        }
    }

    @Test
    void sendPropagatesSyncProducerException() {
        MockProducer<String, String> mockProducer = newMockProducer(true);
        try (TestReactorKafkaSender sender = new TestReactorKafkaSender(defaultProperties(), mockProducer)) {
            mockProducer.close();

            RuntimeException thrown = assertThrows(RuntimeException.class,
                    () -> sender.send("topic-closed", "payload").block(Duration.ofSeconds(5)));
            assertTrue(thrown instanceof IllegalStateException
                    || thrown.getCause() instanceof IllegalStateException);
        }
    }

    @Test
    void sendSenderRecordAndPublisherShareUnderlyingProducer() {
        MockProducer<String, String> mockProducer = newMockProducer(true);
        try (TestReactorKafkaSender sender = new TestReactorKafkaSender(defaultProperties(), mockProducer)) {
            // Send via kafkaProducer path
            RecordMetadata directMeta = sender.send("topic-direct", "k0", "v0").block(Duration.ofSeconds(5));
            assertNotNull(directMeta);

            // Send single SenderRecord via reactor-kafka KafkaSender path
            SenderRecord<String, String, String> singleRecord =
                    SenderRecord.create(new ProducerRecord<>("topic-sr", "k1", "v1"), "corr-1");
            List<SenderResult<String>> singleResults = sender.send(singleRecord).collectList().block(Duration.ofSeconds(5));

            assertNotNull(singleResults);
            assertEquals(1, singleResults.size());
            assertEquals("corr-1", singleResults.get(0).correlationMetadata());
            assertNull(singleResults.get(0).exception());
            assertEquals("topic-sr", singleResults.get(0).recordMetadata().topic());

            // Send Publisher<SenderRecord> with another correlation type (Integer)
            Flux<SenderRecord<String, String, Integer>> fluxRecords = Flux.range(1, 3)
                    .map(i -> SenderRecord.create(new ProducerRecord<>("topic-flux", "k" + i, "v" + i), i));
            List<SenderResult<Integer>> fluxResults = sender.send(fluxRecords).collectList().block(Duration.ofSeconds(5));

            assertNotNull(fluxResults);
            assertEquals(3, fluxResults.size());
            for (int i = 0; i < 3; i++) {
                assertEquals(i + 1, fluxResults.get(i).correlationMetadata());
                assertNull(fluxResults.get(i).exception());
            }

            // Both kafkaProducer and kafkaSender wrote to the exact same MockProducer instance
            assertEquals(5, mockProducer.history().size());
        }
    }

    @Test
    void sendPublisherContinuesOnErrorWhenStopOnErrorIsFalse() throws InterruptedException {
        MockProducer<String, String> mockProducer = newMockProducer(false);
        try (TestReactorKafkaSender sender = new TestReactorKafkaSender(defaultProperties(), mockProducer)) {
            Flux<SenderRecord<String, String, Integer>> fluxRecords = Flux.range(1, 3)
                    .map(i -> SenderRecord.create(new ProducerRecord<>("topic-err-flux", "v" + i), i));

            List<SenderResult<Integer>> results = new ArrayList<>();
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Throwable> streamError = new AtomicReference<>();

            sender.send(fluxRecords).subscribe(
                    results::add,
                    err -> {
                        streamError.set(err);
                        latch.countDown();
                    },
                    latch::countDown
            );

            // Wait until all 3 records have been submitted to MockProducer
            long deadline = System.currentTimeMillis() + 5000;
            while (mockProducer.history().size() < 3 && System.currentTimeMillis() < deadline) {
                Thread.sleep(10);
            }
            assertEquals(3, mockProducer.history().size());

            assertTrue(mockProducer.completeNext());
            RuntimeException secondError = new RuntimeException("second failed");
            assertTrue(mockProducer.errorNext(secondError));
            assertTrue(mockProducer.completeNext());

            assertTrue(latch.await(5, TimeUnit.SECONDS));
            // reactor-kafka with stopOnError(false) emits all SenderResults (including failed ones)
            // and terminates with firstException after all in-flight records complete.
            assertSame(secondError, streamError.get());
            assertEquals(3, results.size());

            assertNull(results.get(0).exception());
            assertEquals(1, results.get(0).correlationMetadata());

            assertSame(secondError, results.get(1).exception());
            assertEquals(2, results.get(1).correlationMetadata());

            assertNull(results.get(2).exception());
            assertEquals(3, results.get(2).correlationMetadata());
        }
    }

    @Test
    void closeReleasesProducerWhetherKafkaSenderWasUsedOrNot() {
        // Case 1: Only kafkaProducer path used
        MockProducer<String, String> producer1 = newMockProducer(true);
        TestReactorKafkaSender sender1 = new TestReactorKafkaSender(defaultProperties(), producer1);
        sender1.send("topic-1", "v1").block(Duration.ofSeconds(5));
        assertFalse(producer1.closed());
        sender1.close();
        assertTrue(producer1.closed());
        // Idempotent close
        assertDoesNotThrow(sender1::close);

        // Case 2: Both kafkaProducer and kafkaSender paths used
        MockProducer<String, String> producer2 = newMockProducer(true);
        TestReactorKafkaSender sender2 = new TestReactorKafkaSender(defaultProperties(), producer2);
        sender2.send(SenderRecord.create(new ProducerRecord<>("topic-2", "v2"), "c2")).blockLast(Duration.ofSeconds(5));
        assertFalse(producer2.closed());
        sender2.close();
        assertTrue(producer2.closed());
        assertDoesNotThrow(sender2::close);
    }

    @Test
    void kafkaProducerOverloadsSendRecordsProperly() throws Exception {
        MockProducer<String, String> mockProducer = newMockProducer(true);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(
                defaultProperties(), new StringSerializer(), new StringSerializer(), mockProducer)) {

            RecordMetadata m1 = producer.send("t1", "v1").get(5, TimeUnit.SECONDS);
            RecordMetadata m2 = producer.send("t2", "k2", "v2").get(5, TimeUnit.SECONDS);
            RecordMetadata m3 = producer.send("t3", 0, "k3", "v3").get(5, TimeUnit.SECONDS);
            RecordMetadata m4 = producer.send("t4", 1, 777L, "k4", "v4").get(5, TimeUnit.SECONDS);

            assertEquals("t1", m1.topic());
            assertEquals("t2", m2.topic());
            assertEquals("t3", m3.topic());
            assertEquals("t4", m4.topic());

            AtomicReference<RecordMetadata> cbMeta = new AtomicReference<>();
            producer.send("t5", 2, 888L, "k5", "v5", (metadata, exception) -> {
                assertNull(exception);
                cbMeta.set(metadata);
            });
            assertNotNull(cbMeta.get());
            assertEquals("t5", cbMeta.get().topic());

            List<ProducerRecord<String, String>> history = mockProducer.history();
            assertEquals(5, history.size());
            assertEquals(0, history.get(2).partition());
            assertEquals(1, history.get(3).partition());
            assertEquals(777L, history.get(3).timestamp());
            assertEquals(2, history.get(4).partition());
            assertEquals(888L, history.get(4).timestamp());
        }
        assertTrue(mockProducer.closed());
    }
}
