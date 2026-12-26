package io.github.wooenrico.kafka.sender;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.Serializer;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderOptions;
import reactor.kafka.sender.SenderRecord;
import reactor.kafka.sender.SenderResult;
import reactor.kafka.sender.internals.ProducerFactory;

import java.io.Closeable;
import java.util.Properties;

public abstract class ReactorKafkaSender<K, V> implements Closeable {

    protected final Properties properties;
    protected final Serializer<K> keySerializer;
    protected final Serializer<V> valueSerializer;

    private final KafkaProducer<K, V> kafkaProducer;
    private final reactor.kafka.sender.KafkaSender<K, V> kafkaSender;

    public ReactorKafkaSender(Properties properties, Serializer<K> keySerializer, Serializer<V> valueSerializer) {
        this(properties, keySerializer, valueSerializer, new KafkaProducer<>(properties, keySerializer, valueSerializer));
    }

    ReactorKafkaSender(Properties properties, Serializer<K> keySerializer, Serializer<V> valueSerializer, KafkaProducer<K, V> kafkaProducer) {
        this.properties = properties;
        this.keySerializer = keySerializer;
        this.valueSerializer = valueSerializer;
        this.kafkaProducer = kafkaProducer;
        this.kafkaSender = this.createKafkaSender(properties, keySerializer, valueSerializer);
    }

    @Override
    public void close() {
        try {
            this.kafkaSender.close();
        } finally {
            this.kafkaProducer.close();
        }
    }

    /**
     * 异步写入并返回 RecordMetadata。
     * 注意：回调在 Kafka Producer 的 Sender I/O 线程触发，若下游包含阻塞操作建议通过 publishOn 切换调度器。
     *
     * @param producerRecord 生产者记录
     * @return 发送结果
     */
    public Mono<RecordMetadata> send(ProducerRecord<K, V> producerRecord) {
        return Mono.create(sink -> {
            try {
                this.kafkaProducer.send(producerRecord, (metadata, exception) -> {
                    if (exception != null) {
                        sink.error(exception);
                    } else {
                        sink.success(metadata);
                    }
                });
            } catch (Exception e) {
                sink.error(e);
            }
        });
    }

    /**
     * kafka 直接写入
     *
     * @param senderRecord 发送记录
     * @param <T>          关联数据类型
     * @return 发送结果
     */
    public <T> Flux<SenderResult<T>> send(SenderRecord<K, V, T> senderRecord) {
        return this.send(Mono.just(senderRecord));
    }

    /**
     * kafka 直接写入
     *
     * @param senderRecord 发送记录流
     * @param <T>          关联数据类型
     * @return 发送结果流
     */
    public <T> Flux<SenderResult<T>> send(Publisher<? extends SenderRecord<K, V, T>> senderRecord) {
        return this.kafkaSender.send(senderRecord);
    }

    private reactor.kafka.sender.KafkaSender<K, V> createKafkaSender(Properties properties, Serializer<K> keySerializer, Serializer<V> valueSerializer) {
        SenderOptions<K, V> senderOptions = SenderOptions.<K, V>create(properties)
                .withKeySerializer(keySerializer)
                .withValueSerializer(valueSerializer)
                .stopOnError(false);

        ProducerFactory producerFactory = new ProducerFactory() {
            @Override
            @SuppressWarnings("unchecked")
            public <PK, PV> Producer<PK, PV> createProducer(SenderOptions<PK, PV> options) {
                return (Producer<PK, PV>) kafkaProducer.getKafkaProducer();
            }
        };

        return KafkaSender.create(producerFactory, senderOptions);
    }
}
