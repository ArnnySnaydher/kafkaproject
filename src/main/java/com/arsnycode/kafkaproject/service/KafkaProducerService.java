package com.arsnycode.kafkaproject.service;

import com.arsnycode.kafkaproject.model.Mensaje;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Servicio Productor de Kafka
 * Envía mensajes al topic de Kafka
 */
@Slf4j
@Service
public class KafkaProducerService {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topic.name}")
    private String topicName;

    /**
     * Envía un mensaje al topic de Kafka
     * 
     * @param contenido El contenido del mensaje a enviar
     * @return El mensaje enviado con su ID generado
     */
    public Mensaje enviarMensaje(String contenido) {
        // Crear el mensaje con un ID único
        Mensaje mensaje = new Mensaje(contenido);
        mensaje.setId(UUID.randomUUID().toString());
        
        log.info("Enviando mensaje al topic '{}': {}", topicName, mensaje);
        
        // Enviar el mensaje de forma asíncrona
        CompletableFuture<SendResult<String, Object>> future = 
            kafkaTemplate.send(topicName, mensaje.getId(), mensaje);
        
        // Manejar la respuesta de forma asíncrona
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Mensaje enviado exitosamente: [{}] con offset [{}]",
                    mensaje.getId(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Error al enviar el mensaje: [{}]", mensaje.getId(), ex);
            }
        });
        
        return mensaje;
    }
}
