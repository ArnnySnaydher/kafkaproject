package com.arsnycode.kafkaproject.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * Modelo que representa un mensaje que se enviará/recibirá a través de Kafka
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Mensaje {
    
    private String id;
    private String contenido;
    private LocalDateTime timestamp;
    
    public Mensaje(String contenido) {
        this.contenido = contenido;
        this.timestamp = LocalDateTime.now();
    }
}
