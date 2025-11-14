import json
import time
import random
import numpy as np
from kafka import KafkaProducer

# Configuración
KAFKA_SERVER = 'iot.redesuvg.cloud:9092'
TOPIC = '22075' 
SENSOR_ID = 'sensor1'

# Parámetros para distribución normal (Gaussiana)
TEMP_MEDIA = 25.0  # °C (temperatura promedio razonable)
TEMP_STD = 15.0    # Desviación estándar
HUMEDAD_MEDIA = 60  # % (humedad promedio)
HUMEDAD_STD = 20    # Desviación estándar

# Direcciones del viento
DIRECCIONES = ['N', 'NO', 'O', 'SO', 'S', 'SE', 'E', 'NE']

def generar_temperatura():
    """Genera temperatura usando distribución normal (Gaussiana)"""
    temp = np.random.normal(TEMP_MEDIA, TEMP_STD)
    # Asegurar que esté en el rango [0, 110]
    temp = max(0.0, min(110.0, temp))
    return round(temp, 2)

def generar_humedad():
    """Genera humedad usando distribución normal"""
    humedad = int(np.random.normal(HUMEDAD_MEDIA, HUMEDAD_STD))
    # Asegurar que esté en el rango [0, 100]
    humedad = max(0, min(100, humedad))
    return humedad

def generar_direccion_viento():
    """Genera dirección del viento aleatoriamente"""
    return random.choice(DIRECCIONES)

def generar_datos():
    """Genera un conjunto completo de datos meteorológicos"""
    datos = {
        "temperatura": generar_temperatura(),
        "humedad": generar_humedad(),
        "direccion_viento": generar_direccion_viento()
    }
    return datos

def main():
    # Crear el producer de Kafka
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    print(f" Producer iniciado - Enviando datos a topic '{TOPIC}'")
    print(f" Servidor: {KAFKA_SERVER}")
    print("-" * 50)
    
    contador = 0
    
    try:
        while True:
            # Generar datos
            datos = generar_datos()
            
            # Enviar al topic de Kafka
            producer.send(
                topic=TOPIC,
                key=SENSOR_ID.encode('utf-8'),
                value=datos
            )
            
            contador += 1
            print(f" Mensaje #{contador} enviado:")
            print(f"   Temperatura: {datos['temperatura']}°C")
            print(f"   Humedad: {datos['humedad']}%")
            print(f"   Viento: {datos['direccion_viento']}")
            print(f"   JSON: {json.dumps(datos)}")
            print("-" * 50)
            
            # Esperar entre 15 y 30 segundos
            tiempo_espera = random.randint(10, 25)
            time.sleep(tiempo_espera)
            
    except KeyboardInterrupt:
        print("\n Producer detenido por el usuario")
    finally:
        producer.close()
        print(" Conexión cerrada")

if __name__ == "__main__":
    main()