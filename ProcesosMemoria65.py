"""
=============================================================================
SISTEMA DE GESTIÓN INTELIGENTE DE PROCESOS Y MEMORIA
PARA UN CENTRO DE ATENCIÓN VIRTUAL
=============================================================================
Autores : Chavez Cerpa Sebastian / Pilco Quispe Jhon Alexander
Curso   : Laboratorio de Sistemas Operativos
Fase    : 3  |  Avance: 65%
=============================================================================
MÓDULOS CUBIERTOS EN ESTE AVANCE (65%):
   [25%] Concepto de proceso e hilo
   [25%] Ciclo de vida de un proceso
   [25%] Estructura PCB (Process Control Block)
   [25%] Cola de procesos listos y cola de espera
   [25%] Planificador Round Robin
   [65%] Tabla de páginas por proceso
   [65%] Memoria principal con marcos de página (frames)
   [65%] Memoria virtual (swap)
   [65%] Algoritmo de reemplazo de páginas LRU
   [65%] Semáforos para sincronización de recursos compartidos
   [65%] Integración completa procesos ↔ memoria ↔ semáforos
=============================================================================
"""

import time
import random
from enum import Enum
from collections import deque, OrderedDict
from dataclasses import dataclass, field
from typing import Optional, Dict, List

#  SECCIÓN 1 – ESTADOS Y PCB

class Estado(Enum):
    NUEVO      = "NUEVO"
    LISTO      = "LISTO"
    EJECUTANDO = "EJECUTANDO"
    BLOQUEADO  = "BLOQUEADO"
    TERMINADO  = "TERMINADO"


@dataclass
class EntradaTablaPaginas:
    """Una entrada en la tabla de páginas de un proceso."""
    num_pagina   : int
    num_marco    : int  = -1     # -1 = no está en memoria principal
    en_memoria   : bool = False
    en_swap      : bool = False
    dir_swap     : int  = -1     # posición en memoria virtual
    contador_uso : int  = 0      # para LRU


@dataclass
class PCB:
    """Bloque de control de proceso."""
    pid             : int
    nombre          : str
    estado          : Estado = Estado.NUEVO
    prioridad       : int    = 1
    tiempo_burst    : int    = 0
    tiempo_restante : int    = 0
    tiempo_espera   : int    = 0
    tiempo_llegada  : int    = 0
    tiempo_inicio   : int    = -1
    tiempo_fin      : int    = -1
    quantum_usado   : int    = 0
    historial       : list   = field(default_factory=list)
    #Memoria 
    num_paginas     : int    = 0
    tabla_paginas   : dict   = field(default_factory=dict)   # {num_pag: EntradaTablaPaginas}
    paginas_cargadas: list   = field(default_factory=list)   # marcos actualmente en MP
    #Recursos compartidos 
    recursos_solicitados: list = field(default_factory=list)  # semáforos que pide

    def __post_init__(self):
        self.tiempo_restante = self.tiempo_burst
        # Generar tabla de páginas vacía
        for i in range(self.num_paginas):
            self.tabla_paginas[i] = EntradaTablaPaginas(num_pagina=i)

    def cambiar_estado(self, nuevo: Estado, reloj: int):
        anterior = self.estado
        self.estado = nuevo
        self.historial.append(
            f"[t={reloj:>3}] {anterior.value:<10} → {nuevo.value:<10}"
        )

    @property
    def tiempo_retorno(self):
        return (self.tiempo_fin - self.tiempo_llegada) if self.tiempo_fin != -1 else None

    @property
    def tiempo_espera_real(self):
        tr = self.tiempo_retorno
        return (tr - self.tiempo_burst) if tr is not None else None

#  SECCIÓN 2 – MEMORIA PRINCIPAL + MEMORIA VIRTUAL + LRU

class MemoriaPrincipal:
    """
    Simula la memoria principal dividida en marcos (frames).
    Cuando se llena, usa LRU para desalojar páginas hacia memoria virtual.
    """

    def __init__(self, num_marcos: int = 8, tam_pagina: int = 4):
        self.num_marcos  = num_marcos
        self.tam_pagina  = tam_pagina           # KB por página (referencia)
        # marcos[i] = (pid, num_pagina) o None
        self.marcos      : List[Optional[tuple]] = [None] * num_marcos
        self.marcos_libres = list(range(num_marcos))
        # LRU: OrderedDict {(pid, num_pag): tiempo_ultimo_acceso}
        self.lru_cache   : OrderedDict = OrderedDict()
        self.fallos_pagina = 0
        self.accesos_total = 0
        self.log           : List[str] = []
        self._pcbs_ref   : Dict[int, PCB] = {}   # referencia inyectada por GestorMemoria

    # ── acceso a página ───────────────────────
    def acceder_pagina(self, proceso: PCB, num_pagina: int,
                       mem_virtual: 'MemoriaVirtual', reloj: int) -> int:
        """
        Accede a la página `num_pagina` del proceso.
        Retorna el número de marco asignado.
        Lanza fallo de página si no está en memoria y aplica LRU.
        """
        self.accesos_total += 1
        entrada = proceso.tabla_paginas.get(num_pagina)
        if entrada is None:
            return -1

        clave = (proceso.pid, num_pagina)

        if entrada.en_memoria and clave in self.lru_cache:
            # Hit: actualizar posición LRU
            self.lru_cache.move_to_end(clave)
            entrada.contador_uso += 1
            return entrada.num_marco
        elif entrada.en_memoria and clave not in self.lru_cache:
            # Fue desalojada por LRU pero en_memoria no se actualizó: tratar como fallo
            entrada.en_memoria = False
            entrada.num_marco  = -1

        # Fallo de página
        self.fallos_pagina += 1
        self.log.append(
            f"[t={reloj}] FALLO_PÁGINA PID={proceso.pid} pág={num_pagina}"
        )

        if self.marcos_libres:
            marco = self.marcos_libres.pop(0)
        else:
            marco = self._reemplazar_lru(proceso, mem_virtual, reloj)

        # Cargar página en marco
        self.marcos[marco] = (proceso.pid, num_pagina)
        self.lru_cache[clave] = reloj
        self.lru_cache.move_to_end(clave)

        entrada.num_marco  = marco
        entrada.en_memoria = True
        entrada.en_swap    = False
        entrada.contador_uso += 1
        proceso.paginas_cargadas.append(marco)

        self.log.append(
            f"[t={reloj}] CARGA PID={proceso.pid} pág={num_pagina} → marco={marco}"
        )
        return marco

    # LRU 
    def _reemplazar_lru(self, proceso_actual: PCB,
                        mem_virtual: 'MemoriaVirtual', reloj: int) -> int:
        """Desaloja la página menos recientemente usada y retorna el marco libre."""
        # El primero en OrderedDict es el LRU
        clave_lru, _ = next(iter(self.lru_cache.items()))
        self.lru_cache.popitem(last=False)

        pid_victima, pag_victima = clave_lru
        marco = -1

        # Buscar el marco de la víctima en la tabla de marcos
        for i, contenido in enumerate(self.marcos):
            if contenido == (pid_victima, pag_victima):
                marco = i
                break

        # Enviar víctima a swap
        dir_swap = mem_virtual.escribir_pagina(pid_victima, pag_victima)
        self.log.append(
            f"[t={reloj}] LRU_SWAP PID={pid_victima} pág={pag_victima} "
            f"marco={marco} → swap[{dir_swap}]"
        )

        # Actualizar entrada de la víctima en su PCB
        if self._pcbs_ref and pid_victima in self._pcbs_ref:
            pcb_victima = self._pcbs_ref[pid_victima]
            if pag_victima in pcb_victima.tabla_paginas:
                ev = pcb_victima.tabla_paginas[pag_victima]
                ev.en_memoria  = False
                ev.num_marco   = -1
                ev.en_swap     = True
                ev.dir_swap    = dir_swap
                if marco in pcb_victima.paginas_cargadas:
                    pcb_victima.paginas_cargadas.remove(marco)
        self.marcos[marco] = None
        return marco

    #liberar marcos de un proceso 
    def liberar_proceso(self, proceso: PCB, reloj: int):
        """Libera todos los marcos ocupados por el proceso al terminar."""
        for marco in proceso.paginas_cargadas:
            if self.marcos[marco] is not None:
                pid_m, pag_m = self.marcos[marco]
                if pid_m == proceso.pid:
                    self.marcos[marco] = None
                    self.marcos_libres.append(marco)
                    clave = (proceso.pid, pag_m)
                    if clave in self.lru_cache:
                        del self.lru_cache[clave]
        proceso.paginas_cargadas.clear()
        self.log.append(f"[t={reloj}] LIBERA_MEMORIA PID={proceso.pid}")

    #visualización
    def mostrar_estado(self):
        print("\n  ┌─────────────────────────────────────────────────┐")
        print(  "  │           MEMORIA PRINCIPAL (marcos)            │")
        print(  "  ├───────┬─────────────────────────────────────────┤")
        print(  "  │ Marco │ Contenido                               │")
        print(  "  ├───────┼─────────────────────────────────────────┤")
        for i, contenido in enumerate(self.marcos):
            if contenido:
                pid, pag = contenido
                info = f"PID={pid} Página={pag}"
            else:
                info = "[ LIBRE ]"
            print(f"  │  {i:>3}  │ {info:<39} │")
        usados = sum(1 for m in self.marcos if m is not None)
        print(  "  ├───────┴─────────────────────────────────────────┤")
        print(f"  │ Ocupación: {usados}/{self.num_marcos} marcos "
              f"({100*usados//self.num_marcos}%){'':>24}│")
        print(  "  └─────────────────────────────────────────────────┘")

    def mostrar_estadisticas(self):
        tasa = (1 - self.fallos_pagina / max(self.accesos_total, 1)) * 100
        print(f"\n  MEMORIA PRINCIPAL")
        print(f"    Accesos totales : {self.accesos_total}")
        print(f"    Fallos de página: {self.fallos_pagina}")
        print(f"    Tasa de acierto : {tasa:.1f}%")
        print(f"    Marcos totales  : {self.num_marcos}")


class MemoriaVirtual:
    """
    Simula el área de swap (memoria virtual en disco).
    Almacena páginas desalojadas de la memoria principal.
    """

    def __init__(self, capacidad: int = 32):
        self.capacidad  = capacidad
        self.slots      : Dict[int, Optional[tuple]] = {i: None for i in range(capacidad)}
        self.escrituras = 0
        self.lecturas   = 0
        self.log        : List[str] = []

    def escribir_pagina(self, pid: int, num_pagina: int) -> int:
        """Guarda una página en swap. Retorna la dirección asignada."""
        for dir_, contenido in self.slots.items():
            if contenido is None:
                self.slots[dir_] = (pid, num_pagina)
                self.escrituras += 1
                self.log.append(f"SWAP_WRITE PID={pid} pág={num_pagina} → slot={dir_}")
                return dir_
        raise MemoryError("Memoria virtual llena — sin espacio en swap")

    def leer_pagina(self, pid: int, num_pagina: int) -> int:
        """Recupera una página del swap. Retorna la dirección donde estaba."""
        for dir_, contenido in self.slots.items():
            if contenido == (pid, num_pagina):
                self.slots[dir_] = None
                self.lecturas += 1
                self.log.append(f"SWAP_READ PID={pid} pág={num_pagina} ← slot={dir_}")
                return dir_
        return -1

    def mostrar_estado(self):
        ocupados = [(d, c) for d, c in self.slots.items() if c is not None]
        print(f"\n  MEMORIA VIRTUAL (swap) — {len(ocupados)}/{self.capacidad} slots usados")
        if ocupados:
            for dir_, (pid, pag) in ocupados:
                print(f"    slot[{dir_:>2}] → PID={pid} Página={pag}")
        else:
            print("    (vacía)")

    def mostrar_estadisticas(self):
        print(f"\n  MEMORIA VIRTUAL (swap)")
        print(f"    Escrituras (page-out): {self.escrituras}")
        print(f"    Lecturas   (page-in) : {self.lecturas}")
        print(f"    Capacidad            : {self.capacidad} slots")


class GestorMemoria:
    """
    Orquesta la memoria principal y virtual.
    Cuando un proceso necesita páginas, este gestor las carga.
    """

    def __init__(self, num_marcos: int = 8, tam_pagina: int = 4,
                 cap_swap: int = 32):
        self.mp  = MemoriaPrincipal(num_marcos, tam_pagina)
        self.mv  = MemoriaVirtual(cap_swap)
        self.pcbs: Dict[int, PCB] = {}   # referencia a todos los PCBs activos

    def registrar_proceso(self, proceso: PCB):
        self.pcbs[proceso.pid] = proceso
        self.mp._pcbs_ref = self.pcbs   # compartir referencia

    def cargar_paginas_proceso(self, proceso: PCB, reloj: int):
        """Carga las páginas necesarias del proceso al ejecutarse."""
        # Cargar entre 1 y num_paginas páginas por turno de CPU
        paginas_a_cargar = random.sample(
            list(proceso.tabla_paginas.keys()),
            k=min(2, len(proceso.tabla_paginas))
        )
        for pag in paginas_a_cargar:
            self.mp.acceder_pagina(proceso, pag, self.mv, reloj)
            # Actualizar entrada en PCB si estaba en swap
            entrada = proceso.tabla_paginas[pag]
            if entrada.dir_swap != -1:
                self.mv.leer_pagina(proceso.pid, pag)
                entrada.dir_swap  = -1
                entrada.en_swap   = False

    def liberar_proceso(self, proceso: PCB, reloj: int):
        """Libera toda la memoria de un proceso terminado."""
        self.mp.liberar_proceso(proceso, reloj)
        # Limpiar también del swap
        for entrada in proceso.tabla_paginas.values():
            if entrada.en_swap:
                self.mv.leer_pagina(proceso.pid, entrada.num_pagina)
                entrada.en_swap = False
        if proceso.pid in self.pcbs:
            del self.pcbs[proceso.pid]

    def mostrar_estado_completo(self):
        self.mp.mostrar_estado()
        self.mv.mostrar_estado()

#  SECCIÓN 3 – SEMÁFOROS

class Semaforo:
    """
    Implementa un semáforo para sincronización entre procesos concurrentes.
    Controla el acceso a recursos compartidos del centro de atención.
    """

    def __init__(self, nombre: str, valor_inicial: int = 1):
        self.nombre         = nombre
        self.valor          = valor_inicial   # >0 = disponible
        self.max_valor      = valor_inicial
        self.cola_bloqueados: deque = deque()
        self.log            : List[str] = []
        self.operaciones    = 0

    # wait (P)
    def wait(self, proceso: PCB, reloj: int) -> bool:
        """
        Intenta adquirir el semáforo.
        Retorna True si lo adquirió, False si quedó bloqueado.
        """
        self.operaciones += 1
        if self.valor > 0:
            self.valor -= 1
            self.log.append(
                f"[t={reloj}] WAIT PID={proceso.pid} '{self.nombre}' "
                f"adquirido (val={self.valor})"
            )
            return True
        else:
            self.cola_bloqueados.append(proceso)
            self.log.append(
                f"[t={reloj}] WAIT PID={proceso.pid} '{self.nombre}' "
                f"BLOQUEADO (cola={len(self.cola_bloqueados)})"
            )
            return False

    #signal (V)
    def signal(self, reloj: int) -> Optional[PCB]:
        """
        Libera el semáforo.
        Si hay procesos esperando, desbloquea el primero (FIFO).
        Retorna el proceso desbloqueado o None.
        """
        self.operaciones += 1
        if self.cola_bloqueados:
            proceso_desbloqueado = self.cola_bloqueados.popleft()
            self.log.append(
                f"[t={reloj}] SIGNAL '{self.nombre}' desbloquea "
                f"PID={proceso_desbloqueado.pid}"
            )
            return proceso_desbloqueado
        else:
            self.valor = min(self.valor + 1, self.max_valor)
            self.log.append(
                f"[t={reloj}] SIGNAL '{self.nombre}' liberado (val={self.valor})"
            )
            return None

    def mostrar_estado(self):
        estado = "LIBRE" if self.valor > 0 else "OCUPADO"
        cola   = [p.pid for p in self.cola_bloqueados]
        print(f"    {self.nombre:<22} val={self.valor}/{self.max_valor} "
              f"[{estado}]  cola={cola}")


class GestorSemaforos:
    """Administra todos los semáforos del sistema."""

    RECURSOS = [
        ("BD_Principal",    1),   # base de datos principal (exclusión mutua)
        ("Impresora",       2),   # 2 impresoras disponibles
        ("Cache_Consultas", 3),   # cache con capacidad para 3 procesos simultáneos
        ("Cola_Mensajes",   1),   # cola de mensajes (exclusión mutua)
    ]

    def __init__(self):
        self.semaforos: Dict[str, Semaforo] = {}
        for nombre, valor in self.RECURSOS:
            self.semaforos[nombre] = Semaforo(nombre, valor)

    def adquirir_recurso(self, proceso: PCB, recurso: str,
                         reloj: int) -> bool:
        if recurso not in self.semaforos:
            return True
        sem = self.semaforos[recurso]
        adquirido = sem.wait(proceso, reloj)
        if adquirido and recurso not in proceso.recursos_solicitados:
            proceso.recursos_solicitados.append(recurso)
        return adquirido

    def liberar_recurso(self, proceso: PCB, recurso: str,
                        reloj: int) -> Optional[PCB]:
        if recurso not in self.semaforos:
            return None
        sem = self.semaforos[recurso]
        desbloqueado = sem.signal(reloj)
        if recurso in proceso.recursos_solicitados:
            proceso.recursos_solicitados.remove(recurso)
        return desbloqueado

    def liberar_todos(self, proceso: PCB, reloj: int) -> List[PCB]:
        """Libera todos los recursos que tiene un proceso al terminar."""
        desbloqueados = []
        for recurso in list(proceso.recursos_solicitados):
            p = self.liberar_recurso(proceso, recurso, reloj)
            if p:
                desbloqueados.append(p)
        return desbloqueados

    def mostrar_estado(self):
        print("\n  SEMÁFOROS DEL SISTEMA:")
        for sem in self.semaforos.values():
            sem.mostrar_estado()

    def mostrar_estadisticas(self):
        print("\n  SEMÁFOROS — ESTADÍSTICAS:")
        print(f"    {'Recurso':<22} {'Ops':>5}")
        print("    " + "─" * 30)
        for sem in self.semaforos.values():
            print(f"    {sem.nombre:<22} {sem.operaciones:>5}")
        for sem in self.semaforos.values():
            if sem.log:
                print(f"\n    Log '{sem.nombre}':")
                for entrada in sem.log[-6:]:   # últimas 6 entradas
                    print(f"      {entrada}")

#  SECCIÓN 4 – GENERADOR DE SOLICITUDES

class GeneradorSolicitudes:
    _contador_pid = 1

    TIPOS_SOLICITUD = [
        # (nombre, burst_min, burst_max, paginas, recurso_principal)
        ("Consulta_Saldo",    2,  4, 2, "Cache_Consultas"),
        ("Registro_Usuario",  3,  6, 3, "BD_Principal"),
        ("Pago_Servicio",     4,  8, 3, "BD_Principal"),
        ("Soporte_Tecnico",   5, 10, 4, "Cola_Mensajes"),
        ("Descarga_Reporte",  6, 12, 5, "Cache_Consultas"),
        ("Actualizacion_DB",  3,  7, 4, "BD_Principal"),
        ("Emision_Comprobante",4, 8, 3, "Impresora"),
    ]

    @classmethod
    def crear_proceso(cls, tiempo_llegada: int) -> PCB:
        tipo, b_min, b_max, paginas, recurso = random.choice(cls.TIPOS_SOLICITUD)
        proceso = PCB(
            pid            = cls._contador_pid,
            nombre         = f"{tipo}_{cls._contador_pid}",
            tiempo_burst   = random.randint(b_min, b_max),
            prioridad      = random.randint(1, 5),
            tiempo_llegada = tiempo_llegada,
            num_paginas    = paginas,
        )
        proceso.recursos_solicitados = []
        # Guardar qué recurso suele necesitar este tipo
        proceso._recurso_principal = recurso
        cls._contador_pid += 1
        return proceso

    @classmethod
    def generar_lote(cls, cantidad: int) -> list:
        procesos = []
        t = 0
        for _ in range(cantidad):
            procesos.append(cls.crear_proceso(t))
            t += random.randint(0, 2)
        return procesos

#  SECCIÓN 5 – PLANIFICADOR ROUND ROBIN (integrado con memoria y semáforos)

class PlanificadorRoundRobin:
    """
    Planificador Round Robin integrado con:
      - Gestión de memoria (paginación + LRU)
      - Semáforos para sincronización
    """

    def __init__(self, quantum: int = 3, num_marcos: int = 8):
        self.quantum         = quantum
        self.cola_listos     : deque  = deque()
        self.cola_espera     : List[PCB] = []
        self.terminados      : List[PCB] = []
        self.reloj           = 0
        self.proceso_actual  : Optional[PCB] = None
        self.historial_cpu   : List[tuple] = []
        # Subsistemas
        self.gestor_mem      = GestorMemoria(num_marcos=num_marcos)
        self.gestor_sem      = GestorSemaforos()

    #admitir proceso 
    def admitir_proceso(self, proceso: PCB):
        self.gestor_mem.registrar_proceso(proceso)
        proceso.cambiar_estado(Estado.LISTO, self.reloj)
        self.cola_listos.append(proceso)
        print(f"  [+] PID {proceso.pid:>3} '{proceso.nombre}' admitido "
              f"(burst={proceso.tiempo_burst}, págs={proceso.num_paginas})")

    #núcleo
    def ejecutar(self, procesos_entrantes: list, velocidad: float = 0.02):
        pendientes = sorted(procesos_entrantes, key=lambda p: p.tiempo_llegada)
        idx = 0

        self._encabezado()

        while self.cola_listos or pendientes[idx:] or self.proceso_actual:

            # 1) Admitir llegadas
            while idx < len(pendientes) and pendientes[idx].tiempo_llegada <= self.reloj:
                self.admitir_proceso(pendientes[idx])
                idx += 1

            # 2) Elegir proceso
            if not self.proceso_actual and self.cola_listos:
                self.proceso_actual = self.cola_listos.popleft()
                p = self.proceso_actual
                p.cambiar_estado(Estado.EJECUTANDO, self.reloj)
                if p.tiempo_inicio == -1:
                    p.tiempo_inicio = self.reloj
                p.quantum_usado = 0

                # Intentar adquirir recurso compartido
                recurso = getattr(p, '_recurso_principal', None)
                if recurso:
                    adquirido = self.gestor_sem.adquirir_recurso(p, recurso, self.reloj)
                    if not adquirido:
                        # Bloqueado por semáforo
                        p.cambiar_estado(Estado.BLOQUEADO, self.reloj)
                        self.cola_espera.append(p)
                        self.proceso_actual = None
                        print(f"  [🔒] PID {p.pid:>3} BLOQUEADO por semáforo '{recurso}'")
                        self.reloj += 1
                        continue

                # Cargar páginas en memoria
                self.gestor_mem.cargar_paginas_proceso(p, self.reloj)

            # 3) Ejecutar tick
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
                    # Liberar recursos
                    desbloqueados = self.gestor_sem.liberar_todos(p, self.reloj + 1)
                    self.gestor_mem.liberar_proceso(p, self.reloj + 1)
                    self.terminados.append(p)
                    print(f"  [✓] PID {p.pid:>3} '{p.nombre}' TERMINADO t={p.tiempo_fin}")
                    for dp in desbloqueados:
                        dp.cambiar_estado(Estado.LISTO, self.reloj + 1)
                        self.cola_listos.append(dp)
                        if dp in self.cola_espera:
                            self.cola_espera.remove(dp)
                        print(f"  [🔓] PID {dp.pid:>3} desbloqueado por signal")
                    self.proceso_actual = None

                # ¿Agotó quantum?
                elif p.quantum_usado >= self.quantum:
                    recurso = getattr(p, '_recurso_principal', None)
                    if recurso and recurso in p.recursos_solicitados:
                        desbloqueado = self.gestor_sem.liberar_recurso(p, recurso, self.reloj)
                        if desbloqueado:
                            desbloqueado.cambiar_estado(Estado.LISTO, self.reloj)
                            self.cola_listos.append(desbloqueado)
                            if desbloqueado in self.cola_espera:
                                self.cola_espera.remove(desbloqueado)
                            print(f"  [🔓] PID {desbloqueado.pid:>3} desbloqueado")

                    p.cambiar_estado(Estado.LISTO, self.reloj + 1)
                    self.cola_listos.append(p)
                    print(f"  [↺] PID {p.pid:>3} quantum agotado — regresa a cola")
                    self.proceso_actual = None
            else:
                print(f"  t={self.reloj:>3} | CPU: [IDLE]")
                time.sleep(velocidad)

            # 4) Desbloquear cola de espera
            self._procesar_cola_espera()

            self.reloj += 1

        self._mostrar_estadisticas()

    #desbloqueo por tiempo
    def _procesar_cola_espera(self):
        liberados = []
        for p in self.cola_espera:
            recurso = getattr(p, '_recurso_principal', None)
            if recurso:
                adquirido = self.gestor_sem.adquirir_recurso(p, recurso, self.reloj)
                if adquirido:
                    p.cambiar_estado(Estado.LISTO, self.reloj)
                    self.cola_listos.append(p)
                    liberados.append(p)
                    print(f"  [→] PID {p.pid:>3} DESBLOQUEADO (recurso disponible)")
            elif random.random() < 0.30:
                p.cambiar_estado(Estado.LISTO, self.reloj)
                self.cola_listos.append(p)
                liberados.append(p)
                print(f"  [→] PID {p.pid:>3} DESBLOQUEADO")
        for p in liberados:
            self.cola_espera.remove(p)

    #presentación
    def _encabezado(self):
        print("\n" + "═" * 75)
        print("  SIMULACIÓN INTEGRADA: Round Robin + Paginación LRU + Semáforos")
        print(f"  Quantum={self.quantum}  Marcos={self.gestor_mem.mp.num_marcos}  "
              f"Swap={self.gestor_mem.mv.capacidad} slots")
        print("═" * 75)

    def _mostrar_tick(self, p: PCB):
        barra = "█" * p.quantum_usado + "░" * (self.quantum - p.quantum_usado)
        print(f"  t={self.reloj:>3} | PID {p.pid:>3} [{p.nombre:<27}] "
              f"Q=[{barra}] rest={p.tiempo_restante}")

    def _mostrar_estadisticas(self):
        #Tabla de procesos
        print("\n" + "═" * 75)
        print("  ESTADÍSTICAS FINALES — PROCESOS")
        print("═" * 75)
        print(f"  {'PID':<5} {'Nombre':<30} {'Burst':>5} {'Llegada':>7} "
              f"{'Fin':>5} {'Retorno':>7} {'Espera':>6}")
        print("  " + "─" * 65)
        total_ret = total_esp = 0
        for p in sorted(self.terminados, key=lambda x: x.pid):
            ret = p.tiempo_retorno   or 0
            esp = p.tiempo_espera_real or 0
            total_ret += ret
            total_esp += esp
            print(f"  {p.pid:<5} {p.nombre:<30} {p.tiempo_burst:>5} "
                  f"{p.tiempo_llegada:>7} {p.tiempo_fin:>5} {ret:>7} {esp:>6}")
        n = len(self.terminados)
        if n:
            print("  " + "─" * 65)
            print(f"  {'PROMEDIO':<36} {total_ret/n:>7.2f} {total_esp/n:>6.2f}")
        print(f"\n  Procesos completados: {n} | Reloj final: t={self.reloj}")

        #Memoria
        print("\n" + "═" * 75)
        print("  ESTADÍSTICAS — MEMORIA")
        print("═" * 75)
        self.gestor_mem.mp.mostrar_estadisticas()
        self.gestor_mem.mv.mostrar_estadisticas()

        #Semáforos
        print("\n" + "═" * 75)
        print("  ESTADÍSTICAS — SEMÁFOROS")
        print("═" * 75)
        self.gestor_sem.mostrar_estadisticas()

        #Log de memoria (últimas entradas)
        print("\n" + "═" * 75)
        print("  LOG DE MEMORIA (últimas 10 operaciones)")
        print("═" * 75)
        log_completo = self.gestor_mem.mp.log + self.gestor_mem.mv.log
        for entrada in log_completo[-10:]:
            print(f"    {entrada}")
        print("═" * 75)

    def mostrar_tabla_paginas(self, pid: int):
        """Muestra la tabla de páginas de un proceso específico."""
        todos = self.terminados + list(self.cola_listos) + self.cola_espera
        if self.proceso_actual:
            todos.append(self.proceso_actual)
        for p in todos:
            if p.pid == pid:
                print(f"\n  Tabla de páginas — PID {pid} '{p.nombre}':")
                print(f"  {'Página':>6} {'Marco':>6} {'En_MP':>6} {'En_Swap':>8} {'Usos':>5}")
                print("  " + "─" * 38)
                for num, entrada in p.tabla_paginas.items():
                    print(f"  {num:>6} {entrada.num_marco:>6} "
                          f"{'Sí':>6} " if entrada.en_memoria else f"  {num:>6} {'-':>6} {'No':>6} "
                          , end="")
                    print(f"{'Sí':>8} {entrada.contador_uso:>5}" if entrada.en_swap
                          else f"{'No':>8} {entrada.contador_uso:>5}")
                return
        print(f"  PID {pid} no encontrado.")

#  FUNCIÓN PRINCIPAL

def main():
    print("""
╔══════════════════════════════════════════════════════════════════════╗
║   SISTEMA DE GESTIÓN INTELIGENTE DE PROCESOS Y MEMORIA             ║
║   Centro de Atención Virtual  —  Avance 65%                        ║
║   Round Robin + Paginación LRU + Memoria Virtual + Semáforos       ║
╚══════════════════════════════════════════════════════════════════════╝
    """)

    #Configuración
    QUANTUM         = 3    # unidades de tiempo por turno
    NUM_SOLICITUDES = 10   # usuarios simultáneos
    NUM_MARCOS      = 6    # marcos en memoria principal (intencionalmente bajo → más fallos)
    VELOCIDAD       = 0.02 # pausa por tick en segundos

    random.seed(7)

    #Generar solicitudes
    print("  Generando solicitudes de usuarios del centro de atención...")
    solicitudes = GeneradorSolicitudes.generar_lote(NUM_SOLICITUDES)

    print(f"\n  {'PID':<5} {'Nombre':<30} {'Burst':>5} {'Págs':>5} "
          f"{'Llegada':>7} {'Prio':>4}")
    print("  " + "─" * 60)
    for s in solicitudes:
        print(f"  {s.pid:<5} {s.nombre:<30} {s.tiempo_burst:>5} "
              f"{s.num_paginas:>5} {s.tiempo_llegada:>7} {s.prioridad:>4}")

    #Ejecutar
    planificador = PlanificadorRoundRobin(quantum=QUANTUM, num_marcos=NUM_MARCOS)
    planificador.ejecutar(solicitudes, velocidad=VELOCIDAD)

    # Estado final de memoria
    print("\n  Estado final de memoria:")
    planificador.gestor_mem.mostrar_estado_completo()

    #Estado final de semáforos
    planificador.gestor_sem.mostrar_estado()

    #Tabla de páginas de los primeros 2 procesos
    print("\n  Tablas de páginas (primeros 2 procesos):")
    for pid in [1, 2]:
        planificador.mostrar_tabla_paginas(pid)

    print("\n Próximo avance (100%): Sistema de Archivos + Planificación de Disco\n")


if __name__ == "__main__":
    main()