package org.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.spark.SparkConf;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.*;

public class TransactionStreamProcessor {

    public static void main(String[] args) throws InterruptedException {
        SparkConf conf = new SparkConf()
                .setAppName("TransactionStreamProcessor")
                .setMaster("local[*]");

        JavaStreamingContext streamingContext = new JavaStreamingContext(conf, new Duration(5000));

        Map<String, Object> kafkaParams = new HashMap<>();
        kafkaParams.put("bootstrap.servers", "localhost:9092");
        kafkaParams.put("key.deserializer", StringDeserializer.class);
        kafkaParams.put("value.deserializer", StringDeserializer.class);
        kafkaParams.put("group.id", "spark-consumer-group");
        kafkaParams.put("auto.offset.reset", "latest");
        kafkaParams.put("enable.auto.commit", false);

        Collection<String> topics = Collections.singletonList("transactions");

        JavaInputDStream<ConsumerRecord<String, String>> stream =
                KafkaUtils.createDirectStream(
                        streamingContext,
                        LocationStrategies.PreferConsistent(),
                        ConsumerStrategies.Subscribe(topics, kafkaParams)
                );

        ObjectMapper mapper = new ObjectMapper();

        stream.foreachRDD(rdd -> {
            rdd.foreach(record -> {
                try {
                    String json = record.value();
                    JsonNode node = mapper.readTree(json);

                    String txnId = node.get("transactionId").asText();
                    double amount = node.get("amount").asDouble();

                    System.out.println("💸 Transaction Received: " + txnId + " | Amount: " + amount);

                    if (amount > 10000) {
                        System.out.println("🚨 ALERT: High-value transaction detected! " + txnId);
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
        });

        streamingContext.start();
        streamingContext.awaitTermination();
    }
}
