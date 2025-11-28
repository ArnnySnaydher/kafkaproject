package com.arsnycode.kafkaproject.service;

import com.arsnycode.kafkaproject.model.Mensaje;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

/**
 * Servicio Consumidor de Kafka
 * Escucha y procesa mensajes del topic de Kafka
 */
@Slf4j
@Service
public class KafkaConsumerService {

    /**
     * Método que consume mensajes del topic de Kafka
     * Se ejecuta automáticamente cuando llega un nuevo mensaje
     * 
     * @param mensaje El mensaje recibido del topic
     * @param partition La partición desde donde se recibió el mensaje
     * @param offset El offset del mensaje en la partición
     */
    @KafkaListener(
        topics = "${kafka.topic.name}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumirMensaje(
            @Payload Mensaje mensaje,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        
        log.info("========================================");
        log.info("MENSAJE RECIBIDO DEL TOPIC KAFKA");
        log.info("========================================");
        log.info("ID: {}", mensaje.getId());
        log.info("Contenido: {}", mensaje.getContenido());
        log.info("Timestamp: {}", mensaje.getTimestamp());
        log.info("Partición: {}", partition);
        log.info("Offset: {}", offset);
        log.info("========================================");
        
        // Aquí puedes agregar la lógica de procesamiento del mensaje
        procesarMensaje(mensaje);
    }
    
    /**
     * Lógica de procesamiento del mensaje
     * 
     * @param mensaje El mensaje a procesar
     */
    private void procesarMensaje(Mensaje mensaje) {
        // Aquí va tu lógica de negocio
        log.info("Procesando mensaje: {}", mensaje.getContenido());
        
        // Ejemplo de procesamiento
        if (mensaje.getContenido() != null && !mensaje.getContenido().isEmpty()) {
            log.info("Mensaje procesado correctamente");
        } else {
            log.warn("Mensaje recibido sin contenido");
        }
    }
}
