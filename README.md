# 🚀 Proyecto Spring Boot + Apache Kafka

Aplicación completa de Spring Boot integrada con Apache Kafka que demuestra el patrón Productor-Consumidor de mensajería.

## 📋 Descripción

Este proyecto es una demostración práctica de cómo integrar **Spring Boot** con **Apache Kafka** para crear un sistema de mensajería distribuida. Incluye:

- ✅ Productor de mensajes (API REST)
- ✅ Consumidor de mensajes (Listener automático)
- ✅ Configuración completa de Kafka
- ✅ Docker Compose para levantar toda la infraestructura
- ✅ Documentación completa en español

## 🛠️ Tecnologías Utilizadas

- **Java 17**
- **Spring Boot 3.5.7**
- **Spring Kafka**
- **Apache Kafka 7.5.0**
- **Zookeeper**
- **Lombok**
- **Docker & Docker Compose**
- **Maven**

## 📁 Estructura del Proyecto

```
kafkaproject/
├── src/
│   └── main/
│       ├── java/com/arsnycode/kafkaproject/
│       │   ├── KafkaprojectApplication.java
│       │   ├── config/
│       │   │   ├── KafkaProducerConfig.java
│       │   │   └── KafkaConsumerConfig.java
│       │   ├── controller/
│       │   │   └── MessageController.java
│       │   ├── service/
│       │   │   ├── KafkaProducerService.java
│       │   │   └── KafkaConsumerService.java
│       │   └── model/
│       │       └── Mensaje.java
│       └── resources/
│           └── application.properties
├── docker-compose.yml
├── Dockerfile
├── pom.xml
├── README.md
└── DOCUMENTACION.md
```

## 🚀 Inicio Rápido

### Prerequisitos

- Java 17 o superior
- Maven 3.6+
- Docker y Docker Compose
- Postman o curl (para probar la API)

### Paso 1: Levantar Kafka con Docker Compose

```bash
# Navegar al directorio del proyecto
cd kafkaproject

# Levantar Zookeeper y Kafka
docker-compose up -d

# Verificar que los servicios están corriendo
docker-compose ps
```

Servicios disponibles:
- **Zookeeper**: `localhost:2181`
- **Kafka Broker**: `localhost:9092`
- **Kafdrop (UI)**: `http://localhost:9000` ← Para visualizar topics y mensajes

### Paso 2: Compilar la Aplicación

```bash
# Compilar con Maven
mvn clean package

# O usar el wrapper (si está disponible)
./mvnw clean package
```

### Paso 3: Ejecutar la Aplicación

```bash
# Ejecutar el JAR
java -jar target/kafkaproject-0.0.1-SNAPSHOT.jar

# O ejecutar desde tu IDE (IntelliJ IDEA, Eclipse, VS Code)
# Ejecutar la clase: KafkaprojectApplication.java
```

La aplicación estará disponible en: `http://localhost:8080`

## 🧪 Probar la Aplicación

### 1. Health Check

```bash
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

### 2. Enviar un Mensaje a Kafka

**Con curl:**
```bash
curl -X POST http://localhost:8080/api/mensajes/enviar \
  -H "Content-Type: application/json" \
  -d "{\"contenido\": \"¡Hola Kafka!\"}"
```

**Con PowerShell:**
```powershell
Invoke-RestMethod -Uri http://localhost:8080/api/mensajes/enviar `
  -Method POST `
  -ContentType "application/json" `
  -Body '{"contenido": "¡Hola Kafka!"}'
```

**Respuesta:**
```json
{
    "status": "success",
    "mensaje": "Mensaje enviado correctamente a Kafka",
    "data": {
        "id": "uuid-generado",
        "contenido": "¡Hola Kafka!",
        "timestamp": "2025-11-23T22:30:00"
    }
}
```

### 3. Verificar el Consumidor

El consumidor procesará automáticamente el mensaje. Verás en los logs de la aplicación:

```
========================================
MENSAJE RECIBIDO DEL TOPIC KAFKA
========================================
ID: uuid-generado
Contenido: ¡Hola Kafka!
Timestamp: 2025-11-23T22:30:00
Partición: 0
Offset: 0
========================================
```

### 4. Ver Mensajes en Kafdrop (Opcional)

1. Abrir en el navegador: `http://localhost:9000`
2. Click en el topic: `topic-mensajes`
3. Ver todos los mensajes enviados

## 🔌 Endpoints Disponibles

| Método | Endpoint | Descripción |
|--------|----------|-------------|
| `POST` | `/api/mensajes/enviar` | Enviar un mensaje a Kafka |
| `GET` | `/api/mensajes/health` | Verificar estado del servicio |
| `GET` | `/api/mensajes/info` | Información del servicio |

## ⚙️ Configuración

### application.properties

```properties
# Servidor
server.port=8080

# Kafka
spring.kafka.bootstrap-servers=localhost:9092

# Productor
spring.kafka.producer.key-serializer=StringSerializer
spring.kafka.producer.value-serializer=JsonSerializer
spring.kafka.producer.acks=all
spring.kafka.producer.retries=3

# Consumidor
spring.kafka.consumer.group-id=grupo-mensajes
spring.kafka.consumer.key-deserializer=StringDeserializer
spring.kafka.consumer.value-deserializer=JsonDeserializer
spring.kafka.consumer.auto-offset-reset=earliest

# Topic
kafka.topic.name=topic-mensajes
```

## 🐳 Docker Compose

El archivo `docker-compose.yml` incluye:

- **Zookeeper** - Coordinador de Kafka (puerto 2181)
- **Kafka Broker** - Broker de mensajes (puerto 9092)
- **Kafdrop** - Interfaz web para visualizar Kafka (puerto 9000)

### Comandos útiles:

```bash
# Levantar servicios
docker-compose up -d

# Ver logs
docker-compose logs -f kafka

# Detener servicios
docker-compose down

# Eliminar todo (incluyendo volúmenes)
docker-compose down -v

# Ver estado de servicios
docker-compose ps
```

## 🔍 Comandos Kafka Útiles

```bash
# Entrar al contenedor de Kafka
docker exec -it kafka-broker bash

# Listar topics
kafka-topics --list --bootstrap-server localhost:9092

# Describir un topic
kafka-topics --describe --topic topic-mensajes --bootstrap-server localhost:9092

# Consumir mensajes desde la consola
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic topic-mensajes \
  --from-beginning
```

## 📚 Documentación Detallada

Para documentación técnica completa, consulta: **[DOCUMENTACION.md](./DOCUMENTACION.md)**

Incluye:
- Arquitectura del sistema
- Explicación de cada componente
- Configuración detallada de Kafka
- Guía de pruebas paso a paso
- Conceptos de Kafka explicados
- Solución de problemas comunes

## 🎯 Conceptos Clave

### Producer (Productor)
Componente que **envía mensajes** al topic de Kafka. En este proyecto: `KafkaProducerService`

### Consumer (Consumidor)
Componente que **recibe y procesa mensajes** del topic. En este proyecto: `KafkaConsumerService`

### Topic
Canal lógico donde se publican los mensajes. En este proyecto: `topic-mensajes`

### Broker
Servidor de Kafka que almacena y sirve mensajes. Corre en `localhost:9092`

### Zookeeper
Orquestador que coordina los brokers de Kafka. Corre en `localhost:2181`

## 🔧 Solución de Problemas

### Kafka no se conecta

```bash
# Verificar que Kafka está corriendo
docker-compose ps

# Ver logs de Kafka
docker-compose logs kafka

# Reiniciar Kafka
docker-compose restart kafka
```

### El consumidor no recibe mensajes

```bash
# Verificar que el topic existe
docker exec -it kafka-broker kafka-topics --list --bootstrap-server localhost:9092

# Ver si hay mensajes en el topic
docker exec -it kafka-broker kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic topic-mensajes \
  --from-beginning
```

### Errores de compilación con Lombok

Asegúrate de tener habilitado el procesamiento de anotaciones en tu IDE:
- **IntelliJ IDEA**: Settings → Build → Compiler → Annotation Processors → Enable annotation processing
- **Eclipse**: Instalar el plugin de Lombok

## 🎓 Aprendizaje

Este proyecto es ideal para aprender:

✅ Integración de Spring Boot con Kafka  
✅ Patrón Productor-Consumidor  
✅ Mensajería asíncrona  
✅ Configuración de serializadores/deserializadores  
✅ Docker Compose para infraestructura  
✅ API REST con Spring Boot  

## 📝 Licencia

Este proyecto es de código abierto y está disponible para fines educativos.

## 👤 Autor

**Arsnycode**

---

**¡Disfruta programando con Kafka! 🎉**

Si tienes preguntas, revisa la [DOCUMENTACION.md](./DOCUMENTACION.md) para más detalles.
