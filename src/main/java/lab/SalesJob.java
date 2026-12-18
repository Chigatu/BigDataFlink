package lab;

import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public final class SalesJob {
    // Координаты берём из ConsumerRecord, независимо от содержимого JSON.
    static final class Decoder implements KafkaRecordDeserializationSchema<Tuple5<String,String,String,Integer,Long>> {
        @Override
        public void deserialize(ConsumerRecord<byte[],byte[]> record,
                              Collector<Tuple5<String,String,String,Integer,Long>> out) {
            out.collect(Tuple5.of(new String(record.key(), StandardCharsets.UTF_8),
                    new String(record.value(), StandardCharsets.UTF_8), record.topic(),
                    record.partition(), record.offset()));
        }

        @Override
        public TypeInformation<Tuple5<String,String,String,Integer,Long>> getProducedType() {
            return Types.TUPLE(Types.STRING, Types.STRING, Types.STRING, Types.INT, Types.LONG);
        }
    }

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(1);
        env.enableCheckpointing(3000);
        var source = KafkaSource.<Tuple5<String,String,String,Integer,Long>>builder()
                .setBootstrapServers("kafka:9092").setTopics("sales").setGroupId("flink-sales")
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setProperty("enable.auto.commit", "false")
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setDeserializer(new Decoder()).build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka sales").uid("sales-source")
                .map(StarRow::transform).returns(StarRow.class).name("JSON to seven dimensions and fact")
                .uid("sales-star").disableChaining()
                .addSink(new PostgresSink()).name("PostgreSQL star").uid("sales-jdbc");
        env.execute("Kafka to PostgreSQL sales star");
    }
}
