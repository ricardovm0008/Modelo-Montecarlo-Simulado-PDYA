import pika
import json
import threading
import time
from datetime import datetime
from collections import deque
import matplotlib.pyplot as plt
import matplotlib
matplotlib.use("TkAgg")


class MonteCarloDashboard:
    """
    DASHBOARD DEL SISTEMA MONTECARLO DISTRIBUIDO
    - Escucha estadísticas de productor y consumidores
    - Muestra el progreso general, temporal y la distribución de resultados
    """

    def __init__(self):
        # Parámetros de conexión a RabbitMQ
        #self.params = pika.ConnectionParameters("localhost")
        self.params = pika.ConnectionParameters(
                    "172.26.165.228",credentials=pika.PlainCredentials("ricardo", "1234"))

        self.exchange = "dashboard_exchange"

        # Estado interno
        self.producer = {"scenarios_published": 0}
        self.consumers = {}
        self.results = deque(maxlen=2000)

        # Historias temporales para las gráficas
        self.history_time = deque(maxlen=200)
        self.history_pub = deque(maxlen=200)
        self.history_proc = deque(maxlen=200)

        # Objetos de Matplotlib
        self.fig = None
        self.ax = None
        self.last_plot = 0
        self.interval = 1.0      # Tiempo mínimo entre actualizaciones de la gráfica
        self.needs_update = False

        print("📊 Dashboard iniciado...")


    # ============================
    # CONFIGURACIÓN DE COLAS
    # ============================
    def setup_queues(self):
        """Declara el exchange y una cola temporal para recibir mensajes del dashboard."""
        con = pika.BlockingConnection(self.params)
        ch = con.channel()

        ch.exchange_declare(self.exchange, "fanout", durable=True)
        result = ch.queue_declare("", exclusive=True)  # cola anónima y exclusiva
        qname = result.method.queue
        ch.queue_bind(qname, self.exchange)

        con.close()

    # ============================
    # CALLBACK: MENSAJE RECIBIDO
    # ============================
    def on_message(self, ch, method, props, body):
        """Procesa cada mensaje recibido desde RabbitMQ."""
        try:
            msg = json.loads(body)
            tp = msg.get("type")
            data = msg.get("data", {})

            # ---------- ESTADÍSTICAS DEL PRODUCTOR ----------
            if tp == "producer_stats":
                # Actualizar los datos del productor
                self.producer.update(data)

                now = datetime.now()
                self.history_time.append(now)
                self.history_pub.append(data.get("scenarios_published", 0))

                # Mantener la serie de escenarios procesados
                total_proc = sum(
                    c.get("scenarios_processed", 0)
                    for c in self.consumers.values()
                )
                self.history_proc.append(total_proc)

            # ---------- ESTADÍSTICAS DE LOS CONSUMIDORES ----------
            elif tp == "consumer_stats":
                cid = data.get("consumer_id", "unknown")
                self.consumers[cid] = data

                total_proc = sum(
                    c.get("scenarios_processed", 0)
                    for c in self.consumers.values()
                )

                now = datetime.now()
                self.history_time.append(now)
                self.history_proc.append(total_proc)
                # Usar el último valor de escenarios publicados del productor
                self.history_pub.append(
                    self.producer.get("scenarios_published", 0)
                )

            # ---------- RESULTADOS INDIVIDUALES ----------
            elif tp == "result":
                self.results.append(data)

            # ---------- MARCAR QUE SE NECESITA ACTUALIZAR LA GRÁFICA ----------
            if time.time() - self.last_plot >= self.interval:
                self.needs_update = True
                self.last_plot = time.time()

        except Exception as e:
            print("Error procesando mensaje:", e)

    # ============================
    # CÁLCULO DE MÉTRICAS
    # ============================
    def system_metrics(self):
        """
        Calcula métricas agregadas del sistema:
        - publicados, procesados, fallidos, porcentaje de completitud, etc.
        """
        total_pub = self.producer.get("scenarios_published", 0)
        total_proc = sum(
            c.get("scenarios_processed", 0)
            for c in self.consumers.values()
        )
        total_fail = sum(
            c.get("scenarios_failed", 0)
            for c in self.consumers.values()
        )

        # Si por alguna razón no hemos recibido stats del productor,
        # pero sí de consumidores, asumimos que lo publicado = procesado
        if total_pub == 0 and total_proc > 0:
            total_pub = total_proc

        completion = (total_proc / total_pub * 100) if total_pub else 0

        # Cálculo de consumidores activos
        active = 0
        now = datetime.now()
        for c in self.consumers.values():
            t = c.get("last_update")
            if not t:
                continue
            try:
                dt = datetime.fromisoformat(t.replace("Z", "+00:00"))
                if (now - dt).total_seconds() < 30:
                    active += 1
            except Exception:
                active += 1

        return {
            "published": total_pub,
            "processed": total_proc,
            "failed": total_fail,
            "completion": completion,
            "active": active,
            "total_consumers": len(self.consumers),
            "results": len(self.results)
        }

    # ============================
    # INICIALIZACIÓN DE GRÁFICAS
    # ============================
    def init_display(self):
        """Inicializa la ventana y los ejes de Matplotlib."""
        plt.ion()
        self.fig, self.ax = plt.subplots(2, 2, figsize=(12, 8))
        self.fig.suptitle("Dashboard Monte Carlo Distribuido", fontsize=14)

    # ============================
    # ACTUALIZACIÓN DE GRÁFICAS
    # ============================
    def update_display(self):
        """Redibuja todas las gráficas con la información más reciente."""
        if self.fig is None:
            self.init_display()

        # Limpiar todos los subplots
        for a in self.ax.flat:
            a.clear()

        m = self.system_metrics()

        # --- Progreso general (gráfica de pastel) ---
        completado = m["completion"]
        pendiente = 100 - completado
        self.ax[0, 0].pie(
            [completado, pendiente],
            labels=["Completado", "Pendiente"],
            autopct="%1.1f%%"
        )
        self.ax[0, 0].set_title("Progreso General")

        # --- Estadísticas del sistema (barras) ---
        self.ax[0, 1].bar(
            ["Publicados", "Procesados", "Fallidos"],
            [m["published"], m["processed"], m["failed"]]
        )
        self.ax[0, 1].set_title("Estadísticas del Sistema")

        # --- Progreso temporal (series Publicados vs Procesados) ---
        if len(self.history_time) > 1:
            self.ax[1, 0].plot(self.history_time, self.history_pub, label="Publicados")
            self.ax[1, 0].plot(self.history_time, self.history_proc, label="Procesados")
            self.ax[1, 0].legend()
        self.ax[1, 0].set_title("Progreso Temporal")

        # --- Distribución de resultados (histograma) ---
        if self.results:
            vals = [
                r.get("result")
                for r in self.results
                if r.get("result") is not None
            ]
            if vals:
                self.ax[1, 1].hist(vals, bins=20)
        self.ax[1, 1].set_title("Distribución de Resultados")

        plt.tight_layout()
        plt.draw()
        plt.pause(0.01)

    # ============================
    # HILO PARA CONSUMIR MENSAJES
    # ============================
    def start_consuming(self):
        """Inicia un hilo que se mantiene escuchando mensajes del exchange."""

        def runner():
            try:
                con = pika.BlockingConnection(self.params)
                ch = con.channel()

                ch.exchange_declare(self.exchange, "fanout", durable=True)
                result = ch.queue_declare("", exclusive=True)
                qname = result.method.queue
                ch.queue_bind(qname, self.exchange)

                ch.basic_consume(qname, self.on_message, auto_ack=True)
                print("📡 Escuchando mensajes...")
                ch.start_consuming()

            except Exception as e:
                print("Error consumo:", e)

        threading.Thread(target=runner, daemon=True).start()

    # ============================
    # BUCLE PRINCIPAL DEL DASHBOARD
    # ============================
    def run(self):
        """Ejecuta el ciclo principal del dashboard."""
        self.setup_queues()
        self.start_consuming()
        self.init_display()

        try:
            while True:
                time.sleep(0.2)
                if self.needs_update:
                    self.update_display()
                    self.needs_update = False

        except KeyboardInterrupt:
            print("\nDashboard detenido")
            plt.close("all")


# ============================
# EJECUCIÓN DEL DASHBOARD
# ============================
if __name__ == "__main__":
    dash = MonteCarloDashboard()
    dash.run()
