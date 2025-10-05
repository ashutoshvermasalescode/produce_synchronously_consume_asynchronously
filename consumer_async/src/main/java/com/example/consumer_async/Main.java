package com.example.consumer_async;

import com.example.consumer_async.pojo.Student;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.core.datastream.sink.JdbcSink;
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.jdbc.datasource.statements.SimpleJdbcQueryStatement;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class Main {
    public static void main(String[] args) {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        final KafkaSource<Student> kafkaSource = KafkaSource.<Student>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("produce_synchronously_consume_asynchronously_topic")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JsonDeserializationSchema<Student>(Student.class))
                .setGroupId("consume_asynchronously_group_id")
                .build();

        final DataStreamSource<Student> dataStreamSource = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka_source");

        dataStreamSource.print();

        dataStreamSource.sinkTo(new JdbcSink<Student>(DeliveryGuarantee.AT_LEAST_ONCE,
                new SimpleJdbcConnectionProvider(new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:mysql://localhost:3306/students_tbl")
                        .withUsername("root")
                        .withPassword("root")
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .build())
                , JdbcExecutionOptions.builder()
                .withBatchSize(1000)
                .withBatchIntervalMs(200)
                .withMaxRetries(5)
                .build(), null
                , new SimpleJdbcQueryStatement<>("INSERT INTO students_tbl (id,name,percentage) VALUES (?,?,?)",
                (s, o) -> {
                    s.setInt(1, o.getId());
                    s.setString(2, o.getName());
                    s.setFloat(3, (o.getMath() + o.getEnglish()) / 2f);
                })));

        try {
            env.execute();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
