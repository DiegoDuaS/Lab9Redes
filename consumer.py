import json
from kafka import KafkaConsumer
import matplotlib.pyplot as plt
from datetime import datetime
from collections import Counter
import threading
import time

# Configuración
KAFKA_SERVER = 'iot.redesuvg.cloud:9092'
TOPIC = '22075'
GROUP_ID = 'weather_monitor'

# Listas para almacenar datos (thread-safe con lock)
all_temp = []
all_humedad = []
all_viento = []
timestamps = []
data_lock = threading.Lock()

# Configurar matplotlib para modo interactivo
plt.ion()
fig, (ax1, ax2, ax3) = plt.subplots(3, 1, figsize=(12, 10))
fig.suptitle(' Estación Meteorológica - Telemetría en Tiempo Real', fontsize=16)

def procesar_mensaje(mensaje):
    """Procesa el mensaje recibido de Kafka"""
    try:
        datos = json.loads(mensaje.value.decode('utf-8'))
        return datos
    except Exception as e:
        print(f" Error procesando mensaje: {e}")
        return None

def actualizar_graficas():
    """Actualiza las gráficas con los nuevos datos"""
    with data_lock:
        # Limpiar gráficas
        ax1.clear()
        ax2.clear()
        ax3.clear()

        # Gráfica 1: Temperatura
        if all_temp:
            ax1.plot(range(len(all_temp)), all_temp, 'r-', marker='o', linewidth=2, markersize=4)
            ax1.set_ylabel('Temperatura (°C)', fontsize=12)
            ax1.set_title(f'Temperatura - Última: {all_temp[-1]:.2f}°C', fontsize=11)
            ax1.grid(True, alpha=0.3)
            ax1.set_ylim(-5, 115)

        # Gráfica 2: Humedad
        if all_humedad:
            ax2.plot(range(len(all_humedad)), all_humedad, 'b-', marker='s', linewidth=2, markersize=4)
            ax2.set_ylabel('Humedad (%)', fontsize=12)
            ax2.set_title(f'Humedad Relativa - Última: {all_humedad[-1]}%', fontsize=11)
            ax2.grid(True, alpha=0.3)
            ax2.set_ylim(-5, 105)

        # Gráfica 3: Dirección del Viento (Histograma)
        if all_viento:
            conteo = Counter(all_viento)
            direcciones = ['N', 'NE', 'E', 'SE', 'S', 'SO', 'O', 'NO']
            valores = [conteo.get(d, 0) for d in direcciones]

            ax3.bar(direcciones, valores, color='green', alpha=0.7)
            ax3.set_xlabel('Dirección', fontsize=12)
            ax3.set_ylabel('Frecuencia', fontsize=12)
            ax3.set_title(f'Distribución del Viento - Última: {all_viento[-1]}', fontsize=11)
            ax3.grid(True, alpha=0.3, axis='y')

        plt.tight_layout()
        fig.canvas.draw()
        fig.canvas.flush_events()

def consumer_thread():
    """Thread separado para consumir mensajes de Kafka"""
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_SERVER,
        group_id=GROUP_ID,
        auto_offset_reset='latest',
        enable_auto_commit=True,
        value_deserializer=lambda m: m,
        consumer_timeout_ms=1000
    )

    print(f" Consumer iniciado - Escuchando topic '{TOPIC}'")
    print(f" Servidor: {KAFKA_SERVER}")
    print(f" Preparando gráficas...")
    print("-" * 60)

    contador = 0

    try:
        while True:
            messages = consumer.poll(timeout_ms=1000)

            for topic_partition, records in messages.items():
                for mensaje in records:
                    datos = procesar_mensaje(mensaje)

                    if datos:
                        # Agregar datos a las listas
                        with data_lock:
                            all_temp.append(datos['temperatura'])
                            all_humedad.append(datos['humedad'])
                            all_viento.append(datos['direccion_viento'])
                            timestamps.append(datetime.now())

                        # 🔥 ACTUALIZAR GRÁFICA INMEDIATAMENTE
                        actualizar_graficas()

                        # Logs
                        contador += 1
                        timestamp = time.strftime("%H:%M:%S")

                        print(f"\n [{timestamp}] Mensaje #{contador} recibido:")
                        print(f"     Temperatura: {datos['temperatura']}°C")
                        print(f"    Humedad: {datos['humedad']}%")
                        print(f"     Viento: {datos['direccion_viento']}")
                        print(f"    Total de lecturas: {len(all_temp)}")
                        print("-" * 60)

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        print("\n Consumer cerrado")

def main():
    print("=" * 60)
    print("   CONSUMER - ESTACIÓN METEOROLÓGICA")
    print("=" * 60)

    consumer_t = threading.Thread(target=consumer_thread, daemon=True)
    consumer_t.start()

    print("\n Consumer ejecutándose en background")
    print(" Gráficas activas")
    print("⏸  Presiona Ctrl+C para detener\n")

    try:
        while True:
            plt.pause(0.5)
            if not consumer_t.is_alive():
                break

    except KeyboardInterrupt:
        print("\n\n Programa detenido por el usuario")
    finally:
        plt.close('all')

if __name__ == "__main__":
    main()
