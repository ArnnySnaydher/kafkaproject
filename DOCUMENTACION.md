# 📚 DOCUMENTACIÓN TÉCNICA - Spring Boot con Apache Kafka

## 📋 Tabla de Contenidos
1. [Introducción](#introducción)
2. [Arquitectura del Sistema](#arquitectura-del-sistema)
3. [Componentes del Proyecto](#componentes-del-proyecto)
4. [Configuración de Kafka](#configuración-de-kafka)
5. [Servicios y Métodos](#servicios-y-métodos)
6. [Endpoints REST](#endpoints-rest)
7. [Guía de Pruebas](#guía-de-pruebas)
8. [Conceptos de Kafka](#conceptos-de-kafka)

---

## 🎯 Introducción

Este proyecto es una aplicación completa de **Spring Boot** integrada con **Apache Kafka** que demuestra el patrón de mensajería Productor-Consumidor. La aplicación permite enviar y recibir mensajes a través de Kafka de manera asíncrona y confiable.

### Tecnologías Utilizadas
- **Spring Boot 3.5.7** - Framework principal
- **Spring Kafka** - Integración con Apache Kafka
- **Apache Kafka** - Sistema de mensajería distribuida
- **Zookeeper** - Coordinación y orquestación de Kafka
- **Lombok** - Reducción de código boilerplate
- **Docker & Docker Compose** - Contenedorización

---

## 🏗️ Arquitectura del Sistema

```
┌─────────────┐      HTTP POST      ┌──────────────────┐
│   Cliente   │ ──────────────────> │  Spring Boot App │
│ (Postman/   │                     │                  │
│  curl)      │ <────────────────── │  MessageController│
└─────────────┘      Response       └──────────────────┘
                                             │
                                             │ usa
                                             ▼
                                    ┌──────────────────┐
                                    │ ProducerService  │
                                    │ (Envía mensajes) │
                                    └──────────────────┘
                                             │
                                             │ KafkaTemplate
                                             ▼
                                    ┌──────────────────┐
                                    │  Kafka Broker    │
                                    │  (Puerto 9092)   │
                                    │                  │
                                    │  Topic:          │
                                    │  topic-mensajes  │
                                    └──────────────────┘
                                             │
                                             │ @KafkaListener
                                             ▼
                                    ┌──────────────────┐
                                    │ ConsumerService  │
                                    │ (Recibe mensajes)│
                                    └──────────────────┘
                                             │
                                             ▼
                                         [Logs/BD]
```

### Flujo de Funcionamiento

1. **Cliente** envía una petición HTTP POST con un mensaje
2. **MessageController** recibe la petición
3. **KafkaProducerService** envía el mensaje al topic de Kafka
4. **Kafka Broker** almacena el mensaje en el topic
5. **KafkaConsumerService** consume automáticamente el mensaje
6. El mensaje se procesa y se registra en los logs

---

## 🔧 Componentes del Proyecto

### 1. Modelo de Datos

#### `Mensaje.java`
```java
public class Mensaje {
    private String id;           // ID único del mensaje
    private String contenido;    // Contenido del mensaje
    private LocalDateTime timestamp; // Fecha y hora de creación
}
```

**Anotaciones Lombok:**
- `@Data` - Genera getters, setters, toString, equals, hashCode
- `@NoArgsConstructor` - Constructor sin argumentos
- `@AllArgsConstructor` - Constructor con todos los argumentos

---

### 2. Configuración

#### `KafkaProducerConfig.java`

**Propósito:** Configurar cómo se envían los mensajes a Kafka.

**Beans principales:**
- `producerFactory()` - Fábrica de productores con configuración
- `kafkaTemplate()` - Template para enviar mensajes

**Configuraciones clave:**
```properties
BOOTSTRAP_SERVERS: localhost:9092       # Dirección del broker
KEY_SERIALIZER: StringSerializer        # Serializa las claves
VALUE_SERIALIZER: JsonSerializer        # Serializa los valores a JSON
ACKS: all                               # Espera confirmación de todas las réplicas
RETRIES: 3                              # Reintentos en caso de fallo
```

#### `KafkaConsumerConfig.java`

**Propósito:** Configurar cómo se reciben los mensajes desde Kafka.

**Beans principales:**
- `consumerFactory()` - Fábrica de consumidores con configuración
- `kafkaListenerContainerFactory()` - Factory para los listeners

**Configuraciones clave:**
```properties
BOOTSTRAP_SERVERS: localhost:9092           # Dirección del broker
GROUP_ID: grupo-mensajes                    # Identificador del grupo de consumidores
KEY_DESERIALIZER: StringDeserializer        # Deserializa las claves
VALUE_DESERIALIZER: JsonDeserializer        # Deserializa JSON a objetos
AUTO_OFFSET_RESET: earliest                 # Leer desde el principio si no hay offset
```

---

### 3. Servicios

#### `KafkaProducerService.java` - Productor

**Método principal:** `enviarMensaje(String contenido)`

**Funcionalidad:**
1. Crea un objeto `Mensaje` con el contenido recibido
2. Genera un ID único usando UUID
3. Registra el timestamp actual
4. Envía el mensaje al topic de Kafka
5. Maneja callbacks asíncronos para confirmar el envío

**Ejemplo de uso:**
```java
Mensaje mensaje = producerService.enviarMensaje("Hola Kafka!");
// Mensaje enviado con ID único y timestamp
```

**Log de éxito:**
```
Mensaje enviado exitosamente: [uuid] con offset [123]
```

#### `KafkaConsumerService.java` - Consumidor

**Método principal:** `consumirMensaje(@Payload Mensaje mensaje, ...)`

**Anotación @KafkaListener:**
```java
@KafkaListener(
    topics = "${kafka.topic.name}",           // Topic a escuchar
    groupId = "${spring.kafka.consumer.group-id}", // Grupo de consumidores
    containerFactory = "kafkaListenerContainerFactory" // Factory configurado
)
```

**Funcionalidad:**
1. Escucha automáticamente el topic configurado
2. Deserializa el mensaje JSON a objeto `Mensaje`
3. Registra información detallada en los logs
4. Procesa el mensaje con lógica de negocio

**Información capturada:**
- ID del mensaje
- Contenido del mensaje
- Timestamp
- Partición desde donde se leyó
- Offset del mensaje

---

### 4. Controlador REST

#### `MessageController.java`

**Endpoints disponibles:**

##### 1. **POST** `/api/mensajes/enviar`

**Descripción:** Envía un mensaje a Kafka

**Request Body:**
```json
{
    "contenido": "Tu mensaje aquí"
}
```

**Response exitoso (200 OK):**
```json
{
    "status": "success",
    "mensaje": "Mensaje enviado correctamente a Kafka",
    "data": {
        "id": "uuid-generado",
        "contenido": "Tu mensaje aquí",
        "timestamp": "2025-11-23T22:30:00"
    }
}
```

**Response de error (400 Bad Request):**
```json
{
    "error": "El contenido del mensaje no puede estar vacío",
    "status": "error"
}
```

##### 2. **GET** `/api/mensajes/health`

**Descripción:** Verifica el estado del servicio

**Response (200 OK):**
```json
{
    "status": "UP",
    "service": "Kafka Producer Service",
    "message": "El servicio está funcionando correctamente"
}
```

##### 3. **GET** `/api/mensajes/info`

**Descripción:** Información del servicio

**Response (200 OK):**
```json
{
    "application": "Spring Boot Kafka Demo",
    "version": "1.0.0",
    "description": "Aplicación de demostración de Spring Boot con Apache Kafka",
    "endpoints": "POST /api/mensajes/enviar, GET /api/mensajes/health, GET /api/mensajes/info"
}
```

---

## ⚙️ Configuración de Kafka

### Archivo `application.properties`

```properties
# Configuración del servidor
server.port=8080

# Bootstrap Servers - Dirección del broker de Kafka
spring.kafka.bootstrap-servers=localhost:9092

# PRODUCTOR
spring.kafka.producer.key-serializer=StringSerializer
spring.kafka.producer.value-serializer=JsonSerializer
spring.kafka.producer.acks=all        # Espera confirmación de todas las réplicas
spring.kafka.producer.retries=3       # Número de reintentos

# CONSUMIDOR
spring.kafka.consumer.group-id=grupo-mensajes
spring.kafka.consumer.key-deserializer=StringDeserializer
spring.kafka.consumer.value-deserializer=JsonDeserializer
spring.kafka.consumer.auto-offset-reset=earliest  # Leer desde el inicio
spring.kafka.consumer.properties.spring.json.trusted.packages=*

# TOPIC
kafka.topic.name=topic-mensajes
```

### Explicación de Parámetros Importantes

#### Productor

| Parámetro | Valor | Descripción |
|-----------|-------|-------------|
| `acks` | `all` | El productor espera confirmación de todas las réplicas antes de considerar el mensaje como enviado. Mayor confiabilidad. |
| `retries` | `3` | Número de veces que se reintentará enviar un mensaje si falla. |
| `key-serializer` | `StringSerializer` | Convierte la clave del mensaje a bytes. |
| `value-serializer` | `JsonSerializer` | Convierte el objeto Java a JSON antes de enviarlo. |

#### Consumidor

| Parámetro | Valor | Descripción |
|-----------|-------|-------------|
| `group-id` | `grupo-mensajes` | Identificador del grupo de consumidores. Consumidores con el mismo group-id comparten la carga. |
| `auto-offset-reset` | `earliest` | Si no hay offset previo, empieza a leer desde el mensaje más antiguo. |
| `key-deserializer` | `StringDeserializer` | Convierte los bytes de la clave a String. |
| `value-deserializer` | `JsonDeserializer` | Convierte el JSON recibido a objeto Java. |

---

## 🧪 Guía de Pruebas

### Prerequisitos
- Docker y Docker Compose instalados
- Java 17 instalado (para compilar localmente)
- Maven instalado (opcional)

### Paso 1: Levantar Kafka con Docker Compose

```bash
# Navegar al directorio del proyecto
cd d:\Arnny\PROYECTOS\kafkaproject

# Levantar los servicios (Zookeeper y Kafka)
docker-compose up -d

# Verificar que los contenedores están corriendo
docker-compose ps
```

**Servicios levantados:**
- ✅ Zookeeper en puerto `2181`
- ✅ Kafka Broker en puerto `9092`
- ✅ Kafdrop (UI) en puerto `9000`

### Paso 2: Compilar y Ejecutar la Aplicación Spring Boot

**Opción A: Con Maven**
```bash
# Compilar el proyecto
mvn clean package

# Ejecutar la aplicación
java -jar target/kafkaproject-0.0.1-SNAPSHOT.jar
```

**Opción B: Desde el IDE**
- Abrir el proyecto en IntelliJ IDEA o Eclipse
- Ejecutar la clase `KafkaprojectApplication.java`

### Paso 3: Verificar que la Aplicación Está Funcionando

```bash
# Health Check
curl http://localhost:8080/api/mensajes/health
```

**Respuesta esperada:**
```json
{
    "status": "UP",
    "service": "Kafka Producer Service",
    "message": "El servicio está funcionando correctamente"
}
```

### Paso 4: Enviar un Mensaje a Kafka

**Con curl:**
```bash
curl -X POST http://localhost:8080/api/mensajes/enviar \
  -H "Content-Type: application/json" \
  -d "{\"contenido\": \"Hola desde Kafka!\"}"
```

**Con PowerShell:**
```powershell
Invoke-RestMethod -Uri http://localhost:8080/api/mensajes/enviar `
  -Method POST `
  -ContentType "application/json" `
  -Body '{"contenido": "Hola desde Kafka!"}'
```

**Respuesta esperada:**
```json
{
    "status": "success",
    "mensaje": "Mensaje enviado correctamente a Kafka",
    "data": {
        "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
        "contenido": "Hola desde Kafka!",
        "timestamp": "2025-11-23T22:45:30.123456"
    }
}
```

### Paso 5: Verificar que el Consumidor Recibió el Mensaje

**Ver logs de la aplicación:**
```bash
# Si ejecutaste con Maven
# Los logs aparecerán en la consola

# O ver los últimos logs
tail -f logs/spring.log  # Si tienes logging configurado
```

**Logs esperados:**
```
========================================
MENSAJE RECIBIDO DEL TOPIC KAFKA
========================================
ID: a1b2c3d4-e5f6-7890-abcd-ef1234567890
Contenido: Hola desde Kafka!
Timestamp: 2025-11-23T22:45:30.123456
Partición: 0
Offset: 0
========================================
Procesando mensaje: Hola desde Kafka!
Mensaje procesado correctamente
```

### Paso 6: Visualizar Mensajes en Kafdrop (Opcional)

1. Abrir navegador en: `http://localhost:9000`
2. Ver el topic: `topic-mensajes`
3. Explorar los mensajes enviados

### Comandos Útiles de Docker

```bash
# Ver logs de Kafka
docker-compose logs kafka

# Ver logs de Zookeeper
docker-compose logs zookeeper

# Detener todos los servicios
docker-compose down

# Detener y eliminar volúmenes (resetear Kafka)
docker-compose down -v

# Reiniciar un servicio específico
docker-compose restart kafka
```

### Comandos Útiles de Kafka (Desde el contenedor)

```bash
# Entrar al contenedor de Kafka
docker exec -it kafka-broker bash

# Listar todos los topics
kafka-topics --list --bootstrap-server localhost:9092

# Describir un topic
kafka-topics --describe --topic topic-mensajes --bootstrap-server localhost:9092

# Consumir mensajes del topic (desde el inicio)
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic topic-mensajes \
  --from-beginning

# Crear un topic manualmente (opcional, se auto-crea)
kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic mi-nuevo-topic \
  --partitions 3 \
  --replication-factor 1
```

---

## 📚 Conceptos de Kafka

### ¿Qué es Apache Kafka?

Apache Kafka es una **plataforma de streaming distribuida** que permite:
- Publicar y suscribirse a flujos de datos (mensajes)
- Almacenar flujos de datos de manera confiable
- Procesar flujos de datos en tiempo real

### Componentes Principales

#### 1. **Broker**
- Servidor de Kafka que almacena y sirve mensajes
- Puede haber múltiples brokers en un cluster
- En este proyecto: 1 broker en puerto 9092

#### 2. **Zookeeper**
- Orquestador que coordina los brokers de Kafka
- Mantiene información de configuración y sincronización
- Gestiona la elección de líderes de particiones

#### 3. **Topic (Tema)**
- Canal lógico donde se publican los mensajes
- Similar a una tabla en una base de datos
- En este proyecto: `topic-mensajes`

#### 4. **Producer (Productor)**
- Aplicación que publica mensajes en un topic
- En este proyecto: `KafkaProducerService`

#### 5. **Consumer (Consumidor)**
- Aplicación que se suscribe y lee mensajes de un topic
- En este proyecto: `KafkaConsumerService`

#### 6. **Consumer Group (Grupo de Consumidores)**
- Conjunto de consumidores que comparten la carga de consumir mensajes
- En este proyecto: `grupo-mensajes`

#### 7. **Partition (Partición)**
- División de un topic para paralelización
- Cada partición es una secuencia ordenada de mensajes
- Los mensajes en una partición tienen un offset único

#### 8. **Offset**
- Identificador único de un mensaje dentro de una partición
- Permite a los consumidores trackear qué mensajes han leído

### Ventajas de Usar Kafka

✅ **Alta disponibilidad** - Replicación de datos  
✅ **Escalabilidad** - Añadir brokers fácilmente  
✅ **Durabilidad** - Los mensajes se persisten en disco  
✅ **Alto throughput** - Maneja millones de mensajes por segundo  
✅ **Desacoplamiento** - Productores y consumidores son independientes  
✅ **Procesamiento en tiempo real** - Baja latencia  

### Casos de Uso Comunes

- 🔄 Mensajería entre microservicios
- 📊 Streaming de eventos en tiempo real
- 📝 Logs centralizados
- 🔔 Sistemas de notificaciones
- 📈 Análisis de datos en tiempo real
- 🛒 Procesamiento de transacciones

---

## 🔍 Solución de Problemas

### Problema: Kafka no se conecta

**Síntoma:** Error `Connection refused` o `Broker may not be available`

**Solución:**
```bash
# Verificar que Kafka está corriendo
docker-compose ps

# Ver logs de Kafka
docker-compose logs kafka

# Reiniciar Kafka
docker-compose restart kafka
```

### Problema: El consumidor no recibe mensajes

**Verificar:**
1. Que el topic existe en Kafka
2. Que el consumer group ID es correcto
3. Que el deserializer está configurado correctamente

**Comando para verificar:**
```bash
docker exec -it kafka-broker kafka-topics --list --bootstrap-server localhost:9092
```

### Problema: Error de serialización JSON

**Asegúrate de que:**
- El paquete `com.arsnycode.kafkaproject.model` está en trusted packages
- La clase `Mensaje` tiene constructores adecuados
- Lombok está procesando las anotaciones correctamente

---

## 📞 Contacto y Soporte

Para cualquier duda o problema:
1. Revisar los logs de la aplicación
2. Verificar los logs de Docker Compose
3. Consultar la documentación oficial de Spring Kafka

---

**¡Feliz desarrollo con Kafka! 🚀**
