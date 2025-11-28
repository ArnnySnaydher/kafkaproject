# 🎯 Guía de Inicio Rápido

Sigue estos pasos para levantar y probar el proyecto completo de Spring Boot con Kafka.

---

## ✅ Prerequisitos Verificados

Antes de comenzar, asegúrate de tener instalado:

- ✅ **Docker Desktop** (Windows)
- ✅ **Java 17** o superior
- ✅ **Maven** (opcional, el proyecto incluye Maven Wrapper)

---

## 🚀 Pasos para Levantar el Proyecto

### **Paso 1: Levantar Kafka y Zookeeper con Docker Compose**

Abre PowerShell o Terminal y navega al directorio del proyecto:

```powershell
cd d:\Arnny\PROYECTOS\kafkaproject
```

Levanta los servicios de Kafka:

```powershell
docker-compose up -d
```

**Servicios que se levantarán:**
- 🟢 **Zookeeper** en puerto `2181`
- 🟢 **Kafka Broker** en puerto `9092`
- 🟢 **Kafdrop** (UI de Kafka) en puerto `9000`

Verifica que los contenedores están corriendo:

```powershell
docker-compose ps
```

Deberías ver algo como:

```
NAME              STATUS    PORTS
zookeeper         running   0.0.0.0:2181->2181/tcp
kafka-broker      running   0.0.0.0:9092->9092/tcp, 0.0.0.0:9093->9093/tcp
kafdrop           running   0.0.0.0:9000->9000/tcp
```

---

### **Paso 2: Compilar el Proyecto (Si no lo has hecho)**

```powershell
mvn clean package
```

Esto generará el archivo JAR en `target/kafkaproject-0.0.1-SNAPSHOT.jar`

---

### **Paso 3: Ejecutar la Aplicación Spring Boot**

Hay dos opciones:

**Opción A: Desde la línea de comandos**

```powershell
java -jar target/kafkaproject-0.0.1-SNAPSHOT.jar
```

**Opción B: Desde tu IDE**

1. Abre el proyecto en IntelliJ IDEA, Eclipse o VS Code
2. Busca la clase `KafkaprojectApplication.java`
3. Click derecho → Run

La aplicación se iniciará en: **http://localhost:8080**

---

### **Paso 4: Verificar que Todo Funciona**

#### 🔍 **Health Check**

Abre PowerShell y ejecuta:

```powershell
Invoke-RestMethod -Uri http://localhost:8080/api/mensajes/health
```

**Respuesta esperada:**
```json
{
    "status": "UP",
    "service": "Kafka Producer Service",
    "message": "El servicio está funcionando correctamente"
}
```

#### 📤 **Enviar un Mensaje a Kafka**

```powershell
Invoke-RestMethod -Uri http://localhost:8080/api/mensajes/enviar `
  -Method POST `
  -ContentType "application/json" `
  -Body '{"contenido": "¡Hola desde Kafka!"}'
```

**Respuesta esperada:**
```json
{
    "status": "success",
    "mensaje": "Mensaje enviado correctamente a Kafka",
    "data": {
        "id": "uuid-único",
        "contenido": "¡Hola desde Kafka!",
        "timestamp": "2025-11-23T23:00:00"
    }
}
```

#### 📥 **Verificar que el Consumidor Recibió el Mensaje**

En la consola donde está corriendo la aplicación Spring Boot, deberías ver:

```
========================================
MENSAJE RECIBIDO DEL TOPIC KAFKA
========================================
ID: uuid-único
Contenido: ¡Hola desde Kafka!
Timestamp: 2025-11-23T23:00:00
Partición: 0
Offset: 0
========================================
Procesando mensaje: ¡Hola desde Kafka!
Mensaje procesado correctamente
```

---

### **Paso 5: Ver Mensajes en Kafdrop (Interfaz Gráfica)**

1. Abre tu navegador
2. Ve a: **http://localhost:9000**
3. Haz click en el topic: **topic-mensajes**
4. Verás todos los mensajes que has enviado

---

## 🧪 Pruebas Adicionales

### Enviar Múltiples Mensajes

```powershell
# Mensaje 1
Invoke-RestMethod -Uri http://localhost:8080/api/mensajes/enviar -Method POST -ContentType "application/json" -Body '{"contenido": "Mensaje 1"}'

# Mensaje 2
Invoke-RestMethod -Uri http://localhost:8080/api/mensajes/enviar -Method POST -ContentType "application/json" -Body '{"contenido": "Mensaje 2"}'

# Mensaje 3
Invoke-RestMethod -Uri http://localhost:8080/api/mensajes/enviar -Method POST -ContentType "application/json" -Body '{"contenido": "Mensaje 3"}'
```

Todos los mensajes serán consumidos automáticamente y verás los logs en la consola.

---

## 🛑 Detener los Servicios

### Detener la Aplicación Spring Boot

Presiona `Ctrl + C` en la terminal donde está corriendo.

### Detener Docker Compose

```powershell
docker-compose down
```

Si quieres eliminar también los volúmenes (resetear Kafka):

```powershell
docker-compose down -v
```

---

## 🔧 Comandos Útiles

### Ver logs de Kafka

```powershell
docker-compose logs -f kafka
```

### Ver logs de Zookeeper

```powershell
docker-compose logs -f zookeeper
```

### Reiniciar un servicio

```powershell
docker-compose restart kafka
```

### Listar topics de Kafka

```powershell
docker exec -it kafka-broker kafka-topics --list --bootstrap-server localhost:9092
```

### Consumir mensajes desde la consola de Kafka

```powershell
docker exec -it kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic topic-mensajes --from-beginning
```

---

## 📚 Recursos

- **README.md** - Información general del proyecto
- **DOCUMENTACION.md** - Documentación técnica completa
- **application.properties** - Configuración de Kafka

---

## ❓ Problemas Comunes

### No se puede conectar a Kafka

**Solución:**
```powershell
# Verificar que Kafka está corriendo
docker-compose ps

# Si no está corriendo, levantarlo de nuevo
docker-compose up -d

# Ver logs para diagnosticar
docker-compose logs kafka
```

### Puerto 8080 ya está en uso

**Solución:** Cambia el puerto en `application.properties`:
```properties
server.port=8081
```

### Lombok no funciona en el IDE

**IntelliJ IDEA:**
1. Settings → Build, Execution, Deployment → Compiler → Annotation Processors
2. Habilitar "Enable annotation processing"

**Eclipse:**
1. Descargar lombok.jar
2. Ejecutar: `java -jar lombok.jar`
3. Seleccionar la instalación de Eclipse

---

**¡Listo! Tu proyecto de Spring Boot con Kafka está funcionando correctamente! 🎉**
