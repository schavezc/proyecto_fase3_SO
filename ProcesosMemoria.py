"""
=============================================================================
SISTEMA DE GESTIÓN INTELIGENTE DE PROCESOS Y MEMORIA
PARA UN CENTRO DE ATENCIÓN VIRTUAL
=============================================================================
Autores : Chavez Cerpa Sebastian / Pilco Quispe Jhon Alexander
Curso   : Laboratorio de Sistemas Operativos
Fase    : 3  |  Avance: 25%
=============================================================================
MÓDULOS CUBIERTOS EN ESTE AVANCE (25%):
  ✔ Concepto de proceso e hilo
  ✔ Ciclo de vida de un proceso (Nuevo → Listo → Ejecutando → Bloqueado → Terminado)
  ✔ Estructura PCB (Process Control Block)
  ✔ Cola de procesos listos y cola de espera
  ✔ Planificador Round Robin
=============================================================================
"""

import time
import random
from enum import Enum
from collections import deque
from dataclasses import dataclass, field


# ─────────────────────────────────────────────
#  ESTADOS DEL PROCESO
# ─────────────────────────────────────────────
class Estado(Enum):
    NUEVO      = "NUEVO"
    LISTO      = "LISTO"
    EJECUTANDO = "EJECUTANDO"
    BLOQUEADO  = "BLOQUEADO"
    TERMINADO  = "TERMINADO"


# ─────────────────────────────────────────────
#  PCB – PROCESS CONTROL BLOCK
# ─────────────────────────────────────────────
@dataclass
class PCB:
    """Bloque de control de proceso. Contiene toda la información de un proceso."""
    pid            : int
    nombre         : str
    estado         : Estado = Estado.NUEVO
    prioridad      : int    = 1          # 1 = baja … 5 = alta
    tiempo_burst   : int    = 0          # ráfagas totales de CPU que necesita (en unidades)
    tiempo_restante: int    = 0          # ráfagas que aún le faltan
    tiempo_espera  : int    = 0          # tiempo acumulado en cola de listos
    tiempo_llegada : int    = 0          # instante en que llegó al sistema
    tiempo_inicio  : int    = -1         # primer instante en que usó la CPU
    tiempo_fin     : int    = -1         # instante en que terminó
    quantum_usado  : int    = 0          # cuánto quantum consumió en el turno actual
    historial      : list   = field(default_factory=list)  # registro de eventos

    def __post_init__(self):
        self.tiempo_restante = self.tiempo_burst

    # ── helpers ──────────────────────────────
    def cambiar_estado(self, nuevo: Estado, reloj: int):
        anterior = self.estado
        self.estado = nuevo
        entrada = (f"[t={reloj:>3}] {anterior.value:<10} → {nuevo.value:<10}")
        self.historial.append(entrada)

    @property
    def tiempo_retorno(self):
        """Tiempo total desde llegada hasta fin (solo si terminado)."""
        if self.tiempo_fin == -1:
            return None
        return self.tiempo_fin - self.tiempo_llegada

    @property
    def tiempo_espera_real(self):
        """Tiempo de espera = retorno - burst."""
        if self.tiempo_retorno is None:
            return None
        return self.tiempo_retorno - self.tiempo_burst


# ─────────────────────────────────────────────
#  GENERADOR DE SOLICITUDES (simula usuarios)
# ─────────────────────────────────────────────
class GeneradorSolicitudes:
    """
    Simula la llegada de solicitudes de usuarios al centro de atención virtual.
    Cada solicitud se convierte en un proceso (PCB).
    """
    _contador_pid = 1

    TIPOS_SOLICITUD = [
        ("Consulta_Saldo",    2, 4),
        ("Registro_Usuario",  3, 6),
        ("Pago_Servicio",     4, 8),
        ("Soporte_Tecnico",   5, 10),
        ("Descarga_Reporte",  6, 12),
        ("Actualizacion_DB",  3, 7),
    ]

    @classmethod
    def crear_proceso(cls, tiempo_llegada: int, nombre: str = None,
                       burst: int = None, prioridad: int = None) -> PCB:
        tipo, burst_min, burst_max = random.choice(cls.TIPOS_SOLICITUD)
        proceso = PCB(
            pid            = cls._contador_pid,
            nombre         = nombre or f"{tipo}_{cls._contador_pid}",
            tiempo_burst   = burst or random.randint(burst_min, burst_max),
            prioridad      = prioridad or random.randint(1, 5),
            tiempo_llegada = tiempo_llegada,
        )
        cls._contador_pid += 1
        return proceso

    @classmethod
    def generar_lote(cls, cantidad: int, tiempo_inicio: int = 0) -> list:
        """Genera un lote de procesos con tiempos de llegada escalonados."""
        procesos = []
        t = tiempo_inicio
        for _ in range(cantidad):
            procesos.append(cls.crear_proceso(t))
            t += random.randint(0, 3)   # llegada escalonada
        return procesos


# ─────────────────────────────────────────────
#  PLANIFICADOR ROUND ROBIN
# ─────────────────────────────────────────────
class PlanificadorRoundRobin:
    """
    Implementa el algoritmo Round Robin para la planificación de CPU.
    Cada proceso recibe un quantum de tiempo; si no termina, vuelve
    al final de la cola de listos.
    """

    def __init__(self, quantum: int = 3):
        self.quantum        = quantum
        self.cola_listos    = deque()       # procesos listos para ejecutar
        self.cola_espera    = []            # procesos bloqueados
        self.terminados     = []            # procesos finalizados
        self.reloj          = 0            # reloj del sistema (unidades de tiempo)
        self.proceso_actual = None
        self.historial_cpu  = []           # registro de uso de CPU por turno

    # ── Agregar procesos ──────────────────────
    def admitir_proceso(self, proceso: PCB):
        """Admite un proceso nuevo y lo pone en cola de listos."""
        proceso.cambiar_estado(Estado.LISTO, self.reloj)
        self.cola_listos.append(proceso)
        print(f"  [+] PID {proceso.pid:>3} '{proceso.nombre}' admitido "
              f"(burst={proceso.tiempo_burst}, prioridad={proceso.prioridad})")

    # ── Núcleo del planificador ───────────────
    def ejecutar(self, procesos_entrantes: list, velocidad: float = 0.05):
        """
        Ejecuta la simulación Round Robin hasta que no queden procesos.

        Args:
            procesos_entrantes: lista de PCB ordenados por tiempo_llegada.
            velocidad: segundos reales de pausa por unidad de tiempo (demo visual).
        """
        pendientes = sorted(procesos_entrantes, key=lambda p: p.tiempo_llegada)
        idx_pendientes = 0

        self._encabezado()

        while (self.cola_listos or pendientes[idx_pendientes:]
               or self.proceso_actual):

            # 1) Admitir procesos que llegaron en este instante
            while (idx_pendientes < len(pendientes) and
                   pendientes[idx_pendientes].tiempo_llegada <= self.reloj):
                self.admitir_proceso(pendientes[idx_pendientes])
                idx_pendientes += 1

            # 2) Elegir el siguiente proceso si la CPU está libre
            if not self.proceso_actual and self.cola_listos:
                self.proceso_actual = self.cola_listos.popleft()
                self.proceso_actual.cambiar_estado(Estado.EJECUTANDO, self.reloj)
                if self.proceso_actual.tiempo_inicio == -1:
                    self.proceso_actual.tiempo_inicio = self.reloj
                self.proceso_actual.quantum_usado = 0

            # 3) Si hay proceso en CPU, ejecutarlo un tick
            if self.proceso_actual:
                p = self.proceso_actual
                p.tiempo_restante -= 1
                p.quantum_usado   += 1
                self.historial_cpu.append((self.reloj, p.pid, p.nombre))

                self._mostrar_tick(p)
                time.sleep(velocidad)

                # ¿Terminó?
                if p.tiempo_restante == 0:
                    p.tiempo_fin = self.reloj + 1
                    p.cambiar_estado(Estado.TERMINADO, self.reloj + 1)
                    self.terminados.append(p)
                    print(f"  [✓] PID {p.pid:>3} '{p.nombre}' TERMINADO "
                          f"en t={p.tiempo_fin}")
                    self.proceso_actual = None

                # ¿Agotó su quantum?
                elif p.quantum_usado >= self.quantum:
                    # Simular bloqueo ocasional (~20% de probabilidad)
                    if random.random() < 0.20:
                        p.cambiar_estado(Estado.BLOQUEADO, self.reloj + 1)
                        self.cola_espera.append(p)
                        print(f"  [~] PID {p.pid:>3} BLOQUEADO — irá a cola de espera")
                    else:
                        p.cambiar_estado(Estado.LISTO, self.reloj + 1)
                        self.cola_listos.append(p)
                        print(f"  [↺] PID {p.pid:>3} quantum agotado — regresa a cola")
                    self.proceso_actual = None
            else:
                # CPU ociosa
                self.historial_cpu.append((self.reloj, None, "IDLE"))
                print(f"  t={self.reloj:>3} | CPU: [IDLE]")
                time.sleep(velocidad)

            # 4) Desbloquear procesos de la cola de espera (simplificado)
            self._procesar_cola_espera()

            self.reloj += 1

        self._mostrar_estadisticas()

    # ── Cola de espera ────────────────────────
    def _procesar_cola_espera(self):
        """
        Desbloquea procesos con cierta probabilidad por tick
        (simula que el recurso que esperaban quedó disponible).
        """
        liberados = []
        for p in self.cola_espera:
            if random.random() < 0.40:   # 40% de chance de desbloquearse
                p.cambiar_estado(Estado.LISTO, self.reloj)
                self.cola_listos.append(p)
                liberados.append(p)
                print(f"  [→] PID {p.pid:>3} DESBLOQUEADO — vuelve a cola de listos")
        for p in liberados:
            self.cola_espera.remove(p)

    # ── Presentación en consola ───────────────
    def _encabezado(self):
        print("\n" + "═" * 70)
        print("  PLANIFICADOR ROUND ROBIN — Centro de Atención Virtual")
        print(f"  Quantum = {self.quantum} unidades de tiempo")
        print("═" * 70)

    def _mostrar_tick(self, p: PCB):
        barra = "█" * p.quantum_usado + "░" * (self.quantum - p.quantum_usado)
        print(f"  t={self.reloj:>3} | CPU: PID {p.pid:>3} [{p.nombre:<25}] "
              f"quantum=[{barra}] restante={p.tiempo_restante}")

    def _mostrar_estadisticas(self):
        print("\n" + "═" * 70)
        print("  ESTADÍSTICAS FINALES")
        print("═" * 70)
        print(f"  {'PID':<5} {'Nombre':<28} {'Burst':>5} {'Llegada':>7} "
              f"{'Fin':>5} {'Retorno':>7} {'Espera':>6}")
        print("  " + "─" * 65)

        total_espera   = 0
        total_retorno  = 0

        for p in sorted(self.terminados, key=lambda x: x.pid):
            ret  = p.tiempo_retorno  or 0
            esp  = p.tiempo_espera_real or 0
            total_espera  += esp
            total_retorno += ret
            print(f"  {p.pid:<5} {p.nombre:<28} {p.tiempo_burst:>5} "
                  f"{p.tiempo_llegada:>7} {p.tiempo_fin:>5} {ret:>7} {esp:>6}")

        n = len(self.terminados)
        if n:
            print("  " + "─" * 65)
            print(f"  {'PROMEDIO':<34} {total_retorno/n:>7.2f} {total_espera/n:>6.2f}")

        print(f"\n  Procesos completados : {n}")
        print(f"  Reloj final          : t={self.reloj}")
        print("═" * 70)

    # ── Historial de un proceso ───────────────
    def mostrar_historial_proceso(self, pid: int):
        todos = self.terminados + list(self.cola_listos) + self.cola_espera
        if self.proceso_actual:
            todos.append(self.proceso_actual)
        for p in todos:
            if p.pid == pid:
                print(f"\n  Historial de PID {pid} — '{p.nombre}':")
                for entrada in p.historial:
                    print(f"    {entrada}")
                return
        print(f"  PID {pid} no encontrado.")


# ─────────────────────────────────────────────
#  FUNCIÓN PRINCIPAL – DEMO
# ─────────────────────────────────────────────
def main():
    print("""
╔══════════════════════════════════════════════════════════════════╗
║   SISTEMA DE GESTIÓN INTELIGENTE DE PROCESOS Y MEMORIA          ║
║   Centro de Atención Virtual  —  Avance 25%                     ║
║   Módulo: Gestión de Procesos + Round Robin                     ║
╚══════════════════════════════════════════════════════════════════╝
    """)

    # ── Configuración ─────────────────────────
    QUANTUM          = 3     # unidades de tiempo por turno
    NUM_SOLICITUDES  = 8     # solicitudes de usuarios a simular
    VELOCIDAD        = 0.03  # segundos de pausa por tick (0 = sin pausa)

    random.seed(42)          # semilla fija para reproducibilidad

    # ── Generar solicitudes de usuarios ───────
    print("  Generando solicitudes de usuarios...")
    solicitudes = GeneradorSolicitudes.generar_lote(NUM_SOLICITUDES)

    print(f"\n  {'PID':<5} {'Nombre':<28} {'Burst':>5} {'Llegada':>7} {'Prioridad':>9}")
    print("  " + "─" * 55)
    for s in solicitudes:
        print(f"  {s.pid:<5} {s.nombre:<28} {s.tiempo_burst:>5} "
              f"{s.tiempo_llegada:>7} {s.prioridad:>9}")

    # ── Ejecutar planificador ──────────────────
    planificador = PlanificadorRoundRobin(quantum=QUANTUM)
    planificador.ejecutar(solicitudes, velocidad=VELOCIDAD)

    # ── Mostrar historial de un proceso ───────
    print("\n  [Demo] Historial de estados del PID 1:")
    planificador.mostrar_historial_proceso(1)

    print("\n  ✔ Simulación completada. (Avance 25%)")
    print("  Próximo avance: Módulo de Memoria — Paginación + LRU\n")


if __name__ == "__main__":
    main()