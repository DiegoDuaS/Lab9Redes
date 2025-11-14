import time
import random
import numpy as np
from kafka import KafkaProducer

# ================================
# CONFIGURACIÓN
# ================================
KAFKA_SERVER = 'iot.redesuvg.cloud:9092'
TOPIC = '22075'

# ================================
# TABLA DE DIRECCIONES
# ================================
DIRECCIONES = ['N', 'NO', 'O', 'SO', 'S', 'SE', 'E', 'NE']

# ================================
# ENCODE
# ================================
def encode_datos(temperatura, humedad, direccion_viento):
    temp_encoded = int(temperatura * 100)
    temp_encoded = max(0, min(11000, temp_encoded))

    humedad_encoded = max(0, min(100, humedad))
    direccion_encoded = DIRECCIONES.index(direccion_viento)

    packed = (temp_encoded & 0x3FFF) | \
             ((humedad_encoded & 0x7F) << 14) | \
             ((direccion_encoded & 0x07) << 21)

    byte1 = (packed >> 16) & 0xFF
    byte2 = (packed >> 8) & 0xFF
    byte3 = packed & 0xFF

    return bytes([byte1, byte2, byte3])

# ================================
# GENERADOR DE DATOS
# ================================
def generar_datos():
    temp = np.random.normal(25.0, 15.0)
    temp = max(0.0, min(110.0, temp))

    humedad = int(np.random.normal(60, 20))
    humedad = max(0, min(100, humedad))

    direccion = random.choice(DIRECCIONES)

    return round(temp, 2), humedad, direccion

# ================================
# PRODUCER
# ================================
def run_producer():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda v: v
    )

    print(" PRODUCER CON COMPRESIÓN (3 BYTES)")
    print(f" Topic: {TOPIC}")
    print(f" Payload máximo: 3 bytes (24 bits)")
    print("-" * 60)

    contador = 0

    try:
        while True:
            temp, humedad, direccion = generar_datos()
            payload = encode_datos(temp, humedad, direccion)

            producer.send(topic=TOPIC, value=payload)

            contador += 1
            print(f"\n Mensaje #{contador}")
            print(f" - Temperatura: {temp}°C")
            print(f" - Humedad: {humedad}%")
            print(f" - Viento: {direccion}")
            print(f" Payload: {payload.hex()} ({len(payload)} bytes)")
            print("-" * 60)

            time.sleep(random.randint(15, 30))

    except KeyboardInterrupt:
        print("\n Producer detenido")
    finally:
        producer.close()


if __name__ == "__main__":
    run_producer()
