package com.arsnycode.kafkaproject.controller;

import com.arsnycode.kafkaproject.model.Mensaje;
import com.arsnycode.kafkaproject.service.KafkaProducerService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

/**
 * Controlador REST para interactuar con Kafka
 * Expone endpoints para enviar mensajes y verificar el estado del servicio
 */
@Slf4j
@RestController
@RequestMapping("/api/mensajes")
public class MessageController {

    @Autowired
    private KafkaProducerService producerService;

    /**
     * Endpoint para enviar un mensaje a Kafka
     * 
     * POST /api/mensajes/enviar
     * Body: { "contenido": "Tu mensaje aquí" }
     * 
     * @param request Mapa con el contenido del mensaje
     * @return ResponseEntity con el mensaje enviado
     */
    @PostMapping("/enviar")
    public ResponseEntity<Map<String, Object>> enviarMensaje(@RequestBody Map<String, String> request) {
        try {
            String contenido = request.get("contenido");
            
            if (contenido == null || contenido.trim().isEmpty()) {
                Map<String, Object> errorResponse = new HashMap<>();
                errorResponse.put("error", "El contenido del mensaje no puede estar vacío");
                errorResponse.put("status", "error");
                return ResponseEntity.badRequest().body(errorResponse);
            }
            
            log.info("Recibida petición para enviar mensaje: {}", contenido);
            
            // Enviar mensaje a Kafka
            Mensaje mensajeEnviado = producerService.enviarMensaje(contenido);
            
            // Preparar respuesta
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("mensaje", "Mensaje enviado correctamente a Kafka");
            response.put("data", mensajeEnviado);
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Error al enviar mensaje a Kafka", e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("error", "Error al enviar mensaje: " + e.getMessage());
            errorResponse.put("status", "error");
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }

    /**
     * Endpoint de health check
     * 
     * GET /api/mensajes/health
     * 
     * @return ResponseEntity con el estado del servicio
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> healthCheck() {
        Map<String, String> response = new HashMap<>();
        response.put("status", "UP");
        response.put("service", "Kafka Producer Service");
        response.put("message", "El servicio está funcionando correctamente");
        
        return ResponseEntity.ok(response);
    }

    /**
     * Endpoint de información del servicio
     * 
     * GET /api/mensajes/info
     * 
     * @return ResponseEntity con información del servicio
     */
    @GetMapping("/info")
    public ResponseEntity<Map<String, String>> info() {
        Map<String, String> response = new HashMap<>();
        response.put("application", "Spring Boot Kafka Demo");
        response.put("version", "1.0.0");
        response.put("description", "Aplicación de demostración de Spring Boot con Apache Kafka");
        response.put("endpoints", "POST /api/mensajes/enviar, GET /api/mensajes/health, GET /api/mensajes/info");
        
        return ResponseEntity.ok(response);
    }
}
