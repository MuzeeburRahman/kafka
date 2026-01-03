package io.kafka;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;


//TIP To <b>Run</b> code, press <shortcut actionId="Run"/> or
// click the <icon src="AllIcons.Actions.Execute"/> icon in the gutter.
public class Producer01 {

    public  static  final Logger log = LoggerFactory.getLogger(Producer01.class.getSimpleName());
    public static void main(String[] args) {

        log.info("Hello and welcome!");
       // Create Producer Properties
        Properties properties = new Properties();
        // Connect to LocalHost
        properties.setProperty("bootstrap.servers", "localhost:9092");

        // Set Producer Properties
        properties.setProperty("key.serializer", StringSerializer.class.getName());
        properties.setProperty("value.serializer", StringSerializer.class.getName());
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);
        ProducerRecord<String, String> record = new ProducerRecord<>("demo-topic", "Hello World");
       for(int i=0;i<10;i++){
        producer.send(record,new Callback() {
            @Override
            public void onCompletion(RecordMetadata recordMetadata, Exception e) {
                if (e == null) {
                    //the record was sent Successfull sent
                    log.info("Received MetaDat \n"+
                             "\n Topics"+recordMetadata.topic()+
                             "\n Partistions"+recordMetadata.partition()+
                             "\n TimeStanp"+recordMetadata.timestamp());
                } else {
                    log.error("Error sending data to topic",e);
                }
            }

        });}
        producer.flush();
        producer.close();

    }
}