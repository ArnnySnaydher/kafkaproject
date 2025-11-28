package com.arsnycode.kafkaproject.config;

import com.arsnycode.kafkaproject.model.Mensaje;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuración del Consumidor de Kafka
 * Define cómo se recibirán los mensajes desde el broker de Kafka
 */
@EnableKafka
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    /**
     * Configuración de las propiedades del consumidor
     */
    @Bean
    public ConsumerFactory<String, Mensaje> consumerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        
        // Dirección del servidor Kafka
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        
        // ID del grupo de consumidores
        configProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        
        // Deserializador para la clave del mensaje
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        
        // Deserializador para el valor del mensaje (JSON)
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        
        // Desde dónde empezar a leer si no hay offset previo
        configProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        // Configuración del deserializador JSON
        JsonDeserializer<Mensaje> deserializer = new JsonDeserializer<>(Mensaje.class);
        deserializer.setRemoveTypeHeaders(false);
        deserializer.addTrustedPackages("*");
        deserializer.setUseTypeMapperForKey(false);

        return new DefaultKafkaConsumerFactory<>(
            configProps,
            new StringDeserializer(),
            deserializer
        );
    }

    /**
     * Factory para crear listeners de Kafka
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Mensaje> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Mensaje> factory = 
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        return factory;
    }
}
