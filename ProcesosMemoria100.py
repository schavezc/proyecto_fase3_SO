"""
=============================================================================
SISTEMA DE GESTIÓN INTELIGENTE DE PROCESOS Y MEMORIA
PARA UN CENTRO DE ATENCIÓN VIRTUAL
=============================================================================
Autores : Chavez Cerpa Sebastian / Pilco Quispe Jhon Alexander
Curso   : Laboratorio de Sistemas Operativos — UCSM
Fase    : 3  |  Avance: 100% COMPLETO
=============================================================================
TODOS LOS MÓDULOS DEL CURSO APLICADOS:
  OK [25%]  1. Concepto de proceso e hilo
  OK [25%]  2. Ciclo de vida de un proceso
  OK [25%]  3. Planificación de procesos (Round Robin)
  OK [25%]  4. PCB — Process Control Block
  OK [25%]  5. Cola de procesos listos y cola de espera
  OK [65%]  5. Comunicación y sincronización mediante semáforos
  OK [65%]  6. Memoria principal y memoria virtual
  OK [65%]  7. Paginación de memoria
  OK [65%]  8. Algoritmo de reemplazo de páginas (LRU)
  OK [100%] 9. Sistema de archivos
  OK [100%] 10. Algoritmos de planificación de discos (FCFS y SSTF)
=============================================================================
"""

import time
import random
import os
from datetime import datetime
from enum import Enum
from collections import deque, OrderedDict
from dataclasses import dataclass, field
from typing import Optional, Dict, List, Tuple

#  SECCIÓN 1 – ESTADOS Y PCB

class Estado(Enum):
    NUEVO      = "NUEVO"
    LISTO      = "LISTO"
    EJECUTANDO = "EJECUTANDO"
    BLOQUEADO  = "BLOQUEADO"
    TERMINADO  = "TERMINADO"


@dataclass
class EntradaTablaPaginas:
    num_pagina   : int
    num_marco    : int  = -1
    en_memoria   : bool = False
    en_swap      : bool = False
    dir_swap     : int  = -1
    contador_uso : int  = 0


@dataclass
class PCB:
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
    num_paginas     : int    = 0
    tabla_paginas   : dict   = field(default_factory=dict)
    paginas_cargadas: list   = field(default_factory=list)
    recursos_solicitados: list = field(default_factory=list)
    #Sistema de archivos
    archivos_abiertos: list  = field(default_factory=list)  # nombres de archivos abiertos
    archivo_resultado: str   = ""                            # archivo de salida del proceso

    def __post_init__(self):
        self.tiempo_restante = self.tiempo_burst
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

#  SECCIÓN 2 – MEMORIA PRINCIPAL + VIRTUAL + LRU

class MemoriaPrincipal:
    def __init__(self, num_marcos: int = 8, tam_pagina: int = 4):
        self.num_marcos    = num_marcos
        self.tam_pagina    = tam_pagina
        self.marcos        : List[Optional[tuple]] = [None] * num_marcos
        self.marcos_libres = list(range(num_marcos))
        self.lru_cache     : OrderedDict = OrderedDict()
        self.fallos_pagina = 0
        self.accesos_total = 0
        self.log           : List[str] = []
        self._pcbs_ref     : Dict[int, PCB] = {}

    def acceder_pagina(self, proceso: PCB, num_pagina: int,
                       mem_virtual: 'MemoriaVirtual', reloj: int) -> int:
        self.accesos_total += 1
        entrada = proceso.tabla_paginas.get(num_pagina)
        if entrada is None:
            return -1
        clave = (proceso.pid, num_pagina)

        if entrada.en_memoria and clave in self.lru_cache:
            self.lru_cache.move_to_end(clave)
            entrada.contador_uso += 1
            return entrada.num_marco
        elif entrada.en_memoria and clave not in self.lru_cache:
            entrada.en_memoria = False
            entrada.num_marco  = -1

        self.fallos_pagina += 1
        self.log.append(f"[t={reloj}] FALLO_PÁGINA PID={proceso.pid} pág={num_pagina}")

        if self.marcos_libres:
            marco = self.marcos_libres.pop(0)
        else:
            marco = self._reemplazar_lru(mem_virtual, reloj)

        self.marcos[marco] = (proceso.pid, num_pagina)
        self.lru_cache[clave] = reloj
        self.lru_cache.move_to_end(clave)
        entrada.num_marco  = marco
        entrada.en_memoria = True
        entrada.en_swap    = False
        entrada.contador_uso += 1
        proceso.paginas_cargadas.append(marco)
        self.log.append(f"[t={reloj}] CARGA PID={proceso.pid} pág={num_pagina} → marco={marco}")
        return marco

    def _reemplazar_lru(self, mem_virtual: 'MemoriaVirtual', reloj: int) -> int:
        clave_lru, _ = next(iter(self.lru_cache.items()))
        self.lru_cache.popitem(last=False)
        pid_v, pag_v = clave_lru
        marco = next((i for i, c in enumerate(self.marcos) if c == (pid_v, pag_v)), -1)
        dir_swap = mem_virtual.escribir_pagina(pid_v, pag_v)
        self.log.append(
            f"[t={reloj}] LRU_SWAP PID={pid_v} pág={pag_v} marco={marco} → swap[{dir_swap}]"
        )
        if self._pcbs_ref and pid_v in self._pcbs_ref:
            pcb_v = self._pcbs_ref[pid_v]
            if pag_v in pcb_v.tabla_paginas:
                ev = pcb_v.tabla_paginas[pag_v]
                ev.en_memoria = False
                ev.num_marco  = -1
                ev.en_swap    = True
                ev.dir_swap   = dir_swap
                if marco in pcb_v.paginas_cargadas:
                    pcb_v.paginas_cargadas.remove(marco)
        self.marcos[marco] = None
        return marco

    def liberar_proceso(self, proceso: PCB, reloj: int):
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

    def mostrar_estado(self):
        print("\n  ┌─────────────────────────────────────────────────┐")
        print(  "  │           MEMORIA PRINCIPAL (marcos)            │")
        print(  "  ├───────┬─────────────────────────────────────────┤")
        print(  "  │ Marco │ Contenido                               │")
        print(  "  ├───────┼─────────────────────────────────────────┤")
        for i, c in enumerate(self.marcos):
            info = f"PID={c[0]} Página={c[1]}" if c else "[ LIBRE ]"
            print(f"  │  {i:>3}  │ {info:<39} │")
        usados = sum(1 for m in self.marcos if m)
        print(  "  ├───────┴─────────────────────────────────────────┤")
        print(f"  │ Ocupación: {usados}/{self.num_marcos} marcos ({100*usados//self.num_marcos}%){'':>23}│")
        print(  "  └─────────────────────────────────────────────────┘")

    def mostrar_estadisticas(self):
        tasa = (1 - self.fallos_pagina / max(self.accesos_total, 1)) * 100
        print(f"\n  MEMORIA PRINCIPAL")
        print(f"    Accesos totales : {self.accesos_total}")
        print(f"    Fallos de página: {self.fallos_pagina}")
        print(f"    Tasa de acierto : {tasa:.1f}%")
        print(f"    Marcos totales  : {self.num_marcos}")


class MemoriaVirtual:
    def __init__(self, capacidad: int = 32):
        self.capacidad  = capacidad
        self.slots      : Dict[int, Optional[tuple]] = {i: None for i in range(capacidad)}
        self.escrituras = 0
        self.lecturas   = 0
        self.log        : List[str] = []

    def escribir_pagina(self, pid: int, num_pagina: int) -> int:
        for d, c in self.slots.items():
            if c is None:
                self.slots[d] = (pid, num_pagina)
                self.escrituras += 1
                self.log.append(f"SWAP_WRITE PID={pid} pág={num_pagina} → slot={d}")
                return d
        raise MemoryError("Swap lleno")

    def leer_pagina(self, pid: int, num_pagina: int) -> int:
        for d, c in self.slots.items():
            if c == (pid, num_pagina):
                self.slots[d] = None
                self.lecturas += 1
                self.log.append(f"SWAP_READ PID={pid} pág={num_pagina} ← slot={d}")
                return d
        return -1

    def mostrar_estado(self):
        ocupados = [(d, c) for d, c in self.slots.items() if c]
        print(f"\n  MEMORIA VIRTUAL (swap) — {len(ocupados)}/{self.capacidad} slots usados")
        for d, (pid, pag) in ocupados:
            print(f"    slot[{d:>2}] → PID={pid} Página={pag}")
        if not ocupados:
            print("    (vacía)")

    def mostrar_estadisticas(self):
        print(f"\n  MEMORIA VIRTUAL (swap)")
        print(f"    Escrituras (page-out): {self.escrituras}")
        print(f"    Lecturas   (page-in) : {self.lecturas}")
        print(f"    Capacidad            : {self.capacidad} slots")


class GestorMemoria:
    def __init__(self, num_marcos: int = 8, tam_pagina: int = 4, cap_swap: int = 32):
        self.mp   = MemoriaPrincipal(num_marcos, tam_pagina)
        self.mv   = MemoriaVirtual(cap_swap)
        self.pcbs : Dict[int, PCB] = {}

    def registrar_proceso(self, proceso: PCB):
        self.pcbs[proceso.pid] = proceso
        self.mp._pcbs_ref = self.pcbs

    def cargar_paginas_proceso(self, proceso: PCB, reloj: int):
        paginas = random.sample(list(proceso.tabla_paginas.keys()),
                                k=min(2, len(proceso.tabla_paginas)))
        for pag in paginas:
            self.mp.acceder_pagina(proceso, pag, self.mv, reloj)
            entrada = proceso.tabla_paginas[pag]
            if entrada.dir_swap != -1:
                self.mv.leer_pagina(proceso.pid, pag)
                entrada.dir_swap = -1
                entrada.en_swap  = False

    def liberar_proceso(self, proceso: PCB, reloj: int):
        self.mp.liberar_proceso(proceso, reloj)
        for entrada in proceso.tabla_paginas.values():
            if entrada.en_swap:
                self.mv.leer_pagina(proceso.pid, entrada.num_pagina)
                entrada.en_swap = False
        self.pcbs.pop(proceso.pid, None)

    def mostrar_estado_completo(self):
        self.mp.mostrar_estado()
        self.mv.mostrar_estado()

#  SECCIÓN 3 – SEMÁFOROS

class Semaforo:
    def __init__(self, nombre: str, valor_inicial: int = 1):
        self.nombre          = nombre
        self.valor           = valor_inicial
        self.max_valor       = valor_inicial
        self.cola_bloqueados : deque = deque()
        self.log             : List[str] = []
        self.operaciones     = 0

    def wait(self, proceso: PCB, reloj: int) -> bool:
        self.operaciones += 1
        if self.valor > 0:
            self.valor -= 1
            self.log.append(f"[t={reloj}] WAIT PID={proceso.pid} '{self.nombre}' adq (val={self.valor})")
            return True
        self.cola_bloqueados.append(proceso)
        self.log.append(f"[t={reloj}] WAIT PID={proceso.pid} '{self.nombre}' BLOQUEADO")
        return False

    def signal(self, reloj: int) -> Optional[PCB]:
        self.operaciones += 1
        if self.cola_bloqueados:
            p = self.cola_bloqueados.popleft()
            self.log.append(f"[t={reloj}] SIGNAL '{self.nombre}' desbloquea PID={p.pid}")
            return p
        self.valor = min(self.valor + 1, self.max_valor)
        self.log.append(f"[t={reloj}] SIGNAL '{self.nombre}' liberado (val={self.valor})")
        return None

    def mostrar_estado(self):
        estado = "LIBRE" if self.valor > 0 else "OCUPADO"
        cola   = [p.pid for p in self.cola_bloqueados]
        print(f"    {self.nombre:<22} val={self.valor}/{self.max_valor} [{estado}]  cola={cola}")


class GestorSemaforos:
    RECURSOS = [
        ("BD_Principal",    1),
        ("Impresora",       2),
        ("Cache_Consultas", 3),
        ("Cola_Mensajes",   1),
    ]

    def __init__(self):
        self.semaforos: Dict[str, Semaforo] = {n: Semaforo(n, v) for n, v in self.RECURSOS}

    def adquirir_recurso(self, proceso: PCB, recurso: str, reloj: int) -> bool:
        if recurso not in self.semaforos:
            return True
        adq = self.semaforos[recurso].wait(proceso, reloj)
        if adq and recurso not in proceso.recursos_solicitados:
            proceso.recursos_solicitados.append(recurso)
        return adq

    def liberar_recurso(self, proceso: PCB, recurso: str, reloj: int) -> Optional[PCB]:
        if recurso not in self.semaforos:
            return None
        p = self.semaforos[recurso].signal(reloj)
        proceso.recursos_solicitados.discard(recurso) if hasattr(
            proceso.recursos_solicitados, 'discard') else (
            proceso.recursos_solicitados.remove(recurso)
            if recurso in proceso.recursos_solicitados else None)
        return p

    def liberar_todos(self, proceso: PCB, reloj: int) -> List[PCB]:
        result = []
        for r in list(proceso.recursos_solicitados):
            p = self.liberar_recurso(proceso, r, reloj)
            if p:
                result.append(p)
        return result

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
                for e in sem.log[-5:]:
                    print(f"      {e}")

#  SECCIÓN 4 – SISTEMA DE ARCHIVOS

@dataclass
class Archivo:
    """Representa un archivo en el sistema de archivos simulado."""
    nombre      : str
    propietario : int        # PID que lo creó
    contenido   : str  = ""
    tamanio     : int  = 0   # bytes simulados
    creado_en   : int  = 0   # reloj de creación
    modificado  : int  = 0
    permisos    : str  = "rw"
    abierto_por : List[int] = field(default_factory=list)  # PIDs con el archivo abierto
    bloqueado   : bool = False  # bloqueado para escritura exclusiva

    def escribir(self, datos: str, pid: int, reloj: int):
        if self.bloqueado and pid not in self.abierto_por:
            raise PermissionError(f"Archivo '{self.nombre}' bloqueado")
        self.contenido  += datos
        self.tamanio     = len(self.contenido)
        self.modificado  = reloj

    def leer(self) -> str:
        return self.contenido

    def info(self) -> str:
        return (f"'{self.nombre}' | PID={self.propietario} | "
                f"{self.tamanio}B | permisos={self.permisos}")


class SistemaArchivos:
    def __init__(self):
        self.archivos       : Dict[str, Archivo] = {}   # nombre → Archivo
        self.directorio_raiz= "/"
        self.directorios    : Dict[str, List[str]] = {"/": [], "/logs": [], "/resultados": []}
        self.operaciones_io : List[dict] = []  # cola de solicitudes pendientes de disco
        self.log            : List[str]  = []
        self.total_lecturas = 0
        self.total_escrituras = 0
        self.total_creaciones = 0

    #CREAR
    def crear_archivo(self, nombre: str, directorio: str,
                      pid: int, reloj: int) -> Archivo:
        ruta = f"{directorio}/{nombre}"
        if ruta in self.archivos:
            self.log.append(f"[t={reloj}] WARN: '{ruta}' ya existe, PID={pid}")
            return self.archivos[ruta]

        archivo = Archivo(nombre=ruta, propietario=pid,
                          creado_en=reloj, modificado=reloj)
        self.archivos[ruta] = archivo
        if directorio in self.directorios:
            self.directorios[directorio].append(ruta)
        else:
            self.directorios[directorio] = [ruta]

        self.total_creaciones += 1
        self.log.append(f"[t={reloj}] CREATE PID={pid} → '{ruta}'")
        # Generar solicitud de disco
        self._generar_solicitud_disco("WRITE", ruta, pid, reloj)
        return archivo

    #ABRIR
    def abrir_archivo(self, ruta: str, pid: int, reloj: int,
                      modo: str = "rw") -> Optional[Archivo]:
        if ruta not in self.archivos:
            self.log.append(f"[t={reloj}] ERROR OPEN: '{ruta}' no existe, PID={pid}")
            return None
        archivo = self.archivos[ruta]
        if pid not in archivo.abierto_por:
            archivo.abierto_por.append(pid)
        if "w" in modo:
            archivo.bloqueado = True
        self.log.append(f"[t={reloj}] OPEN PID={pid} '{ruta}' modo={modo}")
        self._generar_solicitud_disco("READ", ruta, pid, reloj)
        return archivo

    #ESCRIBIR
    def escribir_archivo(self, ruta: str, datos: str, pid: int, reloj: int) -> bool:
        if ruta not in self.archivos:
            return False
        archivo = self.archivos[ruta]
        try:
            archivo.escribir(datos, pid, reloj)
            self.total_escrituras += 1
            self.log.append(f"[t={reloj}] WRITE PID={pid} '{ruta}' ({len(datos)}B)")
            self._generar_solicitud_disco("WRITE", ruta, pid, reloj)
            return True
        except PermissionError as e:
            self.log.append(f"[t={reloj}] PERM_ERROR: {e}")
            return False

    #LEER
    def leer_archivo(self, ruta: str, pid: int, reloj: int) -> str:
        if ruta not in self.archivos:
            return ""
        self.total_lecturas += 1
        self.log.append(f"[t={reloj}] READ PID={pid} '{ruta}'")
        self._generar_solicitud_disco("READ", ruta, pid, reloj)
        return self.archivos[ruta].leer()

    #CERRAR
    def cerrar_archivo(self, ruta: str, pid: int, reloj: int):
        if ruta not in self.archivos:
            return
        archivo = self.archivos[ruta]
        if pid in archivo.abierto_por:
            archivo.abierto_por.remove(pid)
        if not archivo.abierto_por:
            archivo.bloqueado = False
        self.log.append(f"[t={reloj}] CLOSE PID={pid} '{ruta}'")

    #ELIMINAR
    def eliminar_archivo(self, ruta: str, pid: int, reloj: int) -> bool:
        if ruta not in self.archivos:
            return False
        archivo = self.archivos[ruta]
        if archivo.abierto_por:
            self.log.append(f"[t={reloj}] ERROR DELETE: '{ruta}' en uso por {archivo.abierto_por}")
            return False
        del self.archivos[ruta]
        for d in self.directorios.values():
            if ruta in d:
                d.remove(ruta)
        self.log.append(f"[t={reloj}] DELETE PID={pid} '{ruta}'")
        self._generar_solicitud_disco("WRITE", ruta, pid, reloj)
        return True

    #Generar solicitud de disco
    def _generar_solicitud_disco(self, tipo: str, ruta: str, pid: int, reloj: int):
        """Cada operación de archivo genera una solicitud de acceso al disco."""
        cilindro = hash(ruta) % 200   # mapear ruta a cilindro (0-199)
        self.operaciones_io.append({
            "tipo"    : tipo,
            "ruta"    : ruta,
            "pid"     : pid,
            "cilindro": cilindro,
            "reloj"   : reloj,
        })

    #Listar directorio
    def listar_directorio(self, directorio: str = "/"):
        archivos = self.directorios.get(directorio, [])
        print(f"\n  📁 Directorio '{directorio}' ({len(archivos)} archivos):")
        if not archivos:
            print("    (vacío)")
        for ruta in archivos:
            a = self.archivos.get(ruta)
            if a:
                abierto = f" [ABIERTO por {a.abierto_por}]" if a.abierto_por else ""
                print(f"    {a.info()}{abierto}")

    #Mostrar todos los archivos
    def mostrar_todos(self):
        print(f"\n  SISTEMA DE ARCHIVOS — {len(self.archivos)} archivos registrados")
        print(f"  {'Ruta':<40} {'PID':>4} {'Tamaño':>7} {'t_creado':>9}")
        print("  " + "─" * 65)
        for ruta, a in sorted(self.archivos.items()):
            print(f"  {ruta:<40} {a.propietario:>4} {a.tamanio:>6}B {a.creado_en:>9}")

    def mostrar_estadisticas(self):
        print(f"\n  SISTEMA DE ARCHIVOS — ESTADÍSTICAS")
        print(f"    Archivos creados  : {self.total_creaciones}")
        print(f"    Lecturas          : {self.total_lecturas}")
        print(f"    Escrituras        : {self.total_escrituras}")
        print(f"    Archivos activos  : {len(self.archivos)}")
        print(f"    Solicitudes disco : {len(self.operaciones_io)}")

#  SECCIÓN 5 – PLANIFICACIÓN DE DISCO (FCFS y SSTF)

class PlanificadorDisco:
    def __init__(self, num_cilindros: int = 200, cabezal_inicial: int = 50):
        self.num_cilindros  = num_cilindros
        self.cabezal        = cabezal_inicial
        self.solicitudes    : List[dict] = []
        self.historial_fcfs : List[dict] = []
        self.historial_sstf : List[dict] = []
        self.log            : List[str]  = []

    def agregar_solicitudes(self, solicitudes: List[dict]):
        """Recibe las solicitudes generadas por el sistema de archivos."""
        for s in solicitudes:
            self.solicitudes.append(s.copy())

    #FCFS
    def ejecutar_fcfs(self) -> Tuple[int, List[int]]:
        """
        First Come First Served: atiende solicitudes en el orden en que llegaron.
        Retorna (movimiento_total, secuencia_cilindros).
        """
        if not self.solicitudes:
            return 0, []

        cabezal       = self.cabezal
        movimiento    = 0
        secuencia     = [cabezal]
        self.historial_fcfs = []

        for sol in self.solicitudes:
            destino     = sol["cilindro"]
            despl       = abs(destino - cabezal)
            movimiento += despl
            self.historial_fcfs.append({
                "desde"    : cabezal,
                "hacia"    : destino,
                "despl"    : despl,
                "tipo"     : sol["tipo"],
                "pid"      : sol["pid"],
                "ruta"     : sol["ruta"],
            })
            self.log.append(
                f"FCFS: cabezal {cabezal:>3} → {destino:>3} "
                f"(despl={despl:>3}) [{sol['tipo']} PID={sol['pid']}]"
            )
            cabezal = destino
            secuencia.append(destino)

        return movimiento, secuencia

    #SSTF
    def ejecutar_sstf(self) -> Tuple[int, List[int]]:
        """
        Shortest Seek Time First: en cada paso atiende la solicitud
        al cilindro más cercano al cabezal actual.
        Retorna (movimiento_total, secuencia_cilindros).
        """
        if not self.solicitudes:
            return 0, []

        pendientes    = self.solicitudes.copy()
        cabezal       = self.cabezal
        movimiento    = 0
        secuencia     = [cabezal]
        self.historial_sstf = []

        while pendientes:
            # Encontrar la solicitud más cercana
            mas_cercana = min(pendientes,
                              key=lambda s: abs(s["cilindro"] - cabezal))
            destino     = mas_cercana["cilindro"]
            despl       = abs(destino - cabezal)
            movimiento += despl
            self.historial_sstf.append({
                "desde" : cabezal,
                "hacia" : destino,
                "despl" : despl,
                "tipo"  : mas_cercana["tipo"],
                "pid"   : mas_cercana["pid"],
                "ruta"  : mas_cercana["ruta"],
            })
            self.log.append(
                f"SSTF: cabezal {cabezal:>3} → {destino:>3} "
                f"(despl={despl:>3}) [{mas_cercana['tipo']} PID={mas_cercana['pid']}]"
            )
            cabezal = destino
            secuencia.append(destino)
            pendientes.remove(mas_cercana)

        return movimiento, secuencia

    #Visualización
    def mostrar_comparacion(self):
        mov_fcfs, seq_fcfs = self.ejecutar_fcfs()
        mov_sstf, seq_sstf = self.ejecutar_sstf()

        print("\n" + "═" * 75)
        print("  PLANIFICACIÓN DE DISCO")
        print("═" * 75)
        print(f"  Cabezal inicial : cilindro {self.cabezal}")
        print(f"  Solicitudes     : {len(self.solicitudes)}")
        print(f"  Cilindros       : 0 – {self.num_cilindros - 1}")

        #FCFS
        print("\n  ── FCFS (First Come First Served) ──────────────────────")
        print(f"  {'#':>3}  {'Desde':>5} {'Hacia':>5} {'Despl':>6}  {'Tipo':<6} {'PID':>4}  Archivo")
        print("  " + "─" * 65)
        for i, h in enumerate(self.historial_fcfs, 1):
            ruta_corta = h['ruta'][-30:] if len(h['ruta']) > 30 else h['ruta']
            print(f"  {i:>3}  {h['desde']:>5} {h['hacia']:>5} {h['despl']:>6}  "
                  f"{h['tipo']:<6} {h['pid']:>4}  {ruta_corta}")
        print(f"\n  Movimiento total FCFS : {mov_fcfs} cilindros")

        #SSTF
        print("\n  ── SSTF (Shortest Seek Time First) ──────────────────────")
        print(f"  {'#':>3}  {'Desde':>5} {'Hacia':>5} {'Despl':>6}  {'Tipo':<6} {'PID':>4}  Archivo")
        print("  " + "─" * 65)
        for i, h in enumerate(self.historial_sstf, 1):
            ruta_corta = h['ruta'][-30:] if len(h['ruta']) > 30 else h['ruta']
            print(f"  {i:>3}  {h['desde']:>5} {h['hacia']:>5} {h['despl']:>6}  "
                  f"{h['tipo']:<6} {h['pid']:>4}  {ruta_corta}")
        print(f"\n  Movimiento total SSTF : {mov_sstf} cilindros")

        #Comparación
        print("\n  ── COMPARACIÓN ─────────────────────────────────────────")
        ahorro = mov_fcfs - mov_sstf
        if mov_fcfs > 0:
            mejora = (ahorro / mov_fcfs) * 100
        else:
            mejora = 0
        print(f"  FCFS total  : {mov_fcfs:>6} cilindros")
        print(f"  SSTF total  : {mov_sstf:>6} cilindros")
        print(f"  Ahorro SSTF : {ahorro:>6} cilindros ({mejora:.1f}% menos movimiento)")
        ganador = "SSTF" if mov_sstf < mov_fcfs else "FCFS" if mov_fcfs < mov_sstf else "EMPATE"
        print(f"  ✔ Algoritmo más eficiente: {ganador}")

        #Diagrama de movimiento
        self._diagrama_movimiento(seq_fcfs, seq_sstf)

    def _diagrama_movimiento(self, seq_fcfs: List[int], seq_sstf: List[int]):
        """Muestra un diagrama visual de los movimientos del cabezal."""
        print("\n  ── DIAGRAMA DE MOVIMIENTO DEL CABEZAL (escala reducida) ──")
        ancho = 60
        escala = self.num_cilindros / ancho

        def barra(pos):
            idx = int(pos / escala)
            return "·" * idx + "▲" + "·" * (ancho - idx - 1)

        print(f"  {'0':<5}{'|':>{ancho//2}}{'199':>5}")
        print(f"  {'─' * (ancho + 2)}")
        for i, (f, s) in enumerate(zip(seq_fcfs[:8], seq_sstf[:8])):
            print(f"  FCFS[{i}] cil={f:>3}  |{barra(f)}|")
            print(f"  SSTF[{i}] cil={s:>3}  |{barra(s)}|")
            if i < min(len(seq_fcfs), len(seq_sstf)) - 1:
                print()

#  SECCIÓN 6 – GENERADOR DE SOLICITUDES

class GeneradorSolicitudes:
    _contador_pid = 1

    TIPOS_SOLICITUD = [
        # (nombre_base, burst_min, burst_max, paginas, recurso, archivo_dir)
        ("Consulta_Saldo",     2,  4, 2, "Cache_Consultas", "/resultados"),
        ("Registro_Usuario",   3,  6, 3, "BD_Principal",    "/logs"),
        ("Pago_Servicio",      4,  8, 3, "BD_Principal",    "/resultados"),
        ("Soporte_Tecnico",    5, 10, 4, "Cola_Mensajes",   "/logs"),
        ("Descarga_Reporte",   6, 12, 5, "Cache_Consultas", "/resultados"),
        ("Actualizacion_DB",   3,  7, 4, "BD_Principal",    "/logs"),
        ("Emision_Comprobante",4,  8, 3, "Impresora",       "/resultados"),
    ]

    @classmethod
    def crear_proceso(cls, tiempo_llegada: int) -> PCB:
        tipo, b_min, b_max, paginas, recurso, directorio = random.choice(cls.TIPOS_SOLICITUD)
        proceso = PCB(
            pid            = cls._contador_pid,
            nombre         = f"{tipo}_{cls._contador_pid}",
            tiempo_burst   = random.randint(b_min, b_max),
            prioridad      = random.randint(1, 5),
            tiempo_llegada = tiempo_llegada,
            num_paginas    = paginas,
        )
        proceso._recurso_principal = recurso
        proceso._directorio        = directorio
        proceso._tipo              = tipo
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

#  SECCIÓN 7 – PLANIFICADOR ROUND ROBIN INTEGRADO

class PlanificadorRoundRobin:
    def __init__(self, quantum: int = 3, num_marcos: int = 8):
        self.quantum        = quantum
        self.cola_listos    : deque    = deque()
        self.cola_espera    : List[PCB] = []
        self.terminados     : List[PCB] = []
        self.reloj          = 0
        self.proceso_actual : Optional[PCB] = None
        self.historial_cpu  : List[tuple]   = []
        # Subsistemas
        self.gestor_mem     = GestorMemoria(num_marcos=num_marcos)
        self.gestor_sem     = GestorSemaforos()
        self.sistema_arch   = SistemaArchivos()        # ← NUEVO
        self.disco          = PlanificadorDisco()      # ← NUEVO

    #Admitir proceso
    def admitir_proceso(self, proceso: PCB):
        self.gestor_mem.registrar_proceso(proceso)
        proceso.cambiar_estado(Estado.LISTO, self.reloj)
        self.cola_listos.append(proceso)

        # Crear archivo de trabajo del proceso al ser admitido
        nombre_arch = f"proc_{proceso.pid}_{proceso._tipo if hasattr(proceso, '_tipo') else 'task'}.dat"
        directorio  = getattr(proceso, '_directorio', '/logs')
        arch = self.sistema_arch.crear_archivo(nombre_arch, directorio,
                                               proceso.pid, self.reloj)
        proceso.archivo_resultado = arch.nombre
        proceso.archivos_abiertos.append(arch.nombre)

        print(f"  [+] PID {proceso.pid:>3} '{proceso.nombre}' admitido "
              f"(burst={proceso.tiempo_burst}, págs={proceso.num_paginas}, "
              f"arch='{nombre_arch}')")

    #Núcleo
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

                # Semáforo
                recurso = getattr(p, '_recurso_principal', None)
                if recurso:
                    if not self.gestor_sem.adquirir_recurso(p, recurso, self.reloj):
                        p.cambiar_estado(Estado.BLOQUEADO, self.reloj)
                        self.cola_espera.append(p)
                        self.proceso_actual = None
                        print(f"  [🔒] PID {p.pid:>3} BLOQUEADO por semáforo '{recurso}'")
                        self.reloj += 1
                        continue

                # Cargar páginas
                self.gestor_mem.cargar_paginas_proceso(p, self.reloj)

                # Abrir archivo de trabajo
                if p.archivo_resultado:
                    self.sistema_arch.abrir_archivo(
                        p.archivo_resultado, p.pid, self.reloj, "rw")

            # 3) Ejecutar tick
            if self.proceso_actual:
                p = self.proceso_actual
                p.tiempo_restante -= 1
                p.quantum_usado   += 1
                self.historial_cpu.append((self.reloj, p.pid, p.nombre))

                # Escritura periódica en archivo (cada 2 ticks)
                if p.quantum_usado % 2 == 0 and p.archivo_resultado:
                    datos = (f"[t={self.reloj}] PID={p.pid} exec tick={p.quantum_usado} "
                             f"rest={p.tiempo_restante}\n")
                    self.sistema_arch.escribir_archivo(
                        p.archivo_resultado, datos, p.pid, self.reloj)

                self._mostrar_tick(p)
                time.sleep(velocidad)

                # ¿Terminó?
                if p.tiempo_restante == 0:
                    p.tiempo_fin = self.reloj + 1
                    p.cambiar_estado(Estado.TERMINADO, self.reloj + 1)

                    # Escribir resultado final en archivo
                    if p.archivo_resultado:
                        resumen = (f"[RESULTADO] PID={p.pid} '{p.nombre}' "
                                   f"finalizado en t={p.tiempo_fin} | "
                                   f"burst={p.tiempo_burst} | "
                                   f"espera={p.tiempo_espera_real}\n")
                        self.sistema_arch.escribir_archivo(
                            p.archivo_resultado, resumen, p.pid, self.reloj + 1)
                        self.sistema_arch.cerrar_archivo(
                            p.archivo_resultado, p.pid, self.reloj + 1)

                    # Liberar semáforos y memoria
                    desbloqueados = self.gestor_sem.liberar_todos(p, self.reloj + 1)
                    self.gestor_mem.liberar_proceso(p, self.reloj + 1)
                    self.terminados.append(p)
                    print(f"  [✓] PID {p.pid:>3} '{p.nombre}' TERMINADO t={p.tiempo_fin}")

                    for dp in desbloqueados:
                        dp.cambiar_estado(Estado.LISTO, self.reloj + 1)
                        self.cola_listos.append(dp)
                        if dp in self.cola_espera:
                            self.cola_espera.remove(dp)
                        print(f"  [🔓] PID {dp.pid:>3} desbloqueado")
                    self.proceso_actual = None

                # ¿Agotó quantum?
                elif p.quantum_usado >= self.quantum:
                    recurso = getattr(p, '_recurso_principal', None)
                    if recurso and recurso in p.recursos_solicitados:
                        db = self.gestor_sem.liberar_recurso(p, recurso, self.reloj)
                        if db:
                            db.cambiar_estado(Estado.LISTO, self.reloj)
                            self.cola_listos.append(db)
                            if db in self.cola_espera:
                                self.cola_espera.remove(db)
                            print(f"  [🔓] PID {db.pid:>3} desbloqueado")
                    # Cerrar archivo temporalmente
                    if p.archivo_resultado:
                        self.sistema_arch.cerrar_archivo(
                            p.archivo_resultado, p.pid, self.reloj)
                    p.cambiar_estado(Estado.LISTO, self.reloj + 1)
                    self.cola_listos.append(p)
                    print(f"  [↺] PID {p.pid:>3} quantum agotado — regresa a cola")
                    self.proceso_actual = None
            else:
                print(f"  t={self.reloj:>3} | CPU: [IDLE]")
                time.sleep(velocidad)

            self._procesar_cola_espera()
            self.reloj += 1

        # Al terminar la simulación: planificar disco con todas las I/O acumuladas
        self.disco.agregar_solicitudes(self.sistema_arch.operaciones_io)

        self._mostrar_estadisticas()

    #Cola de espera
    def _procesar_cola_espera(self):
        liberados = []
        for p in self.cola_espera:
            recurso = getattr(p, '_recurso_principal', None)
            if recurso:
                if self.gestor_sem.adquirir_recurso(p, recurso, self.reloj):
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

    #Presentación
    def _encabezado(self):
        print("\n" + "═" * 75)
        print("  SISTEMA OPERATIVO COMPLETO — Centro de Atención Virtual")
        print(f"  Round Robin(Q={self.quantum}) | Paginación LRU | "
              f"Semáforos | S.Archivos | Disco FCFS/SSTF")
        print("═" * 75)

    def _mostrar_tick(self, p: PCB):
        barra = "█" * p.quantum_usado + "░" * (self.quantum - p.quantum_usado)
        print(f"  t={self.reloj:>3} | PID {p.pid:>3} [{p.nombre:<27}] "
              f"Q=[{barra}] rest={p.tiempo_restante}")

    def _mostrar_estadisticas(self):
        #Procesos
        print("\n" + "═" * 75)
        print("  ESTADÍSTICAS FINALES — PROCESOS")
        print("═" * 75)
        print(f"  {'PID':<5} {'Nombre':<30} {'Burst':>5} {'Llegada':>7} "
              f"{'Fin':>5} {'Retorno':>7} {'Espera':>6}")
        print("  " + "─" * 65)
        total_ret = total_esp = 0
        for p in sorted(self.terminados, key=lambda x: x.pid):
            ret = p.tiempo_retorno    or 0
            esp = p.tiempo_espera_real or 0
            total_ret += ret
            total_esp += esp
            print(f"  {p.pid:<5} {p.nombre:<30} {p.tiempo_burst:>5} "
                  f"{p.tiempo_llegada:>7} {p.tiempo_fin:>5} {ret:>7} {esp:>6}")
        n = len(self.terminados)
        if n:
            print("  " + "─" * 65)
            print(f"  {'PROMEDIO':<36} {total_ret/n:>7.2f} {total_esp/n:>6.2f}")
        print(f"\n  Completados: {n} | Reloj final: t={self.reloj}")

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

        #Sistema de archivos
        print("\n" + "═" * 75)
        print("  ESTADÍSTICAS — SISTEMA DE ARCHIVOS")
        print("═" * 75)
        self.sistema_arch.mostrar_estadisticas()
        self.sistema_arch.mostrar_todos()
        self.sistema_arch.listar_directorio("/resultados")
        self.sistema_arch.listar_directorio("/logs")

        #Log de S.Archivos (últimas 12)
        print("\n  LOG SISTEMA DE ARCHIVOS (últimas 12 operaciones):")
        print("  " + "─" * 60)
        for entrada in self.sistema_arch.log[-12:]:
            print(f"    {entrada}")

        #Disco FCFS y SSTF
        self.disco.mostrar_comparacion()

        #Log de memoria
        print("\n" + "═" * 75)
        print("  LOG DE MEMORIA (últimas 10 operaciones)")
        print("═" * 75)
        log_mem = self.gestor_mem.mp.log + self.gestor_mem.mv.log
        for e in log_mem[-10:]:
            print(f"    {e}")
        print("═" * 75)

    def mostrar_contenido_archivo(self, ruta: str):
        """Muestra el contenido de un archivo del sistema."""
        contenido = self.sistema_arch.leer_archivo(ruta, 0, self.reloj)
        print(f"\n  Contenido de '{ruta}':")
        print("  " + "─" * 50)
        if contenido:
            for linea in contenido.strip().split("\n"):
                print(f"    {linea}")
        else:
            print("    (vacío)")

#  FUNCIÓN PRINCIPAL

def main():
    print("""
╔══════════════════════════════════════════════════════════════════════════╗
║   SISTEMA DE GESTIÓN INTELIGENTE DE PROCESOS Y MEMORIA                 ║
║   Centro de Atención Virtual  —  AVANCE 100% COMPLETO                  ║
║   Chavez Cerpa Sebastian | Pilco Quispe Jhon Alexander                 ║
║   Laboratorio de Sistemas Operativos — UCSM                            ║
╚══════════════════════════════════════════════════════════════════════════╝
    """)

    # ── Configuración ─────────────────────────
    QUANTUM         = 3    # unidades de tiempo por turno
    NUM_SOLICITUDES = 10   # usuarios simultáneos
    NUM_MARCOS      = 6    # marcos en memoria (bajo para provocar más fallos)
    VELOCIDAD       = 0.01 # pausa por tick (reducida para no tardar)

    random.seed(42)

    # ── Generar solicitudes ────────────────────
    print("  Generando solicitudes de usuarios del centro de atención virtual...")
    solicitudes = GeneradorSolicitudes.generar_lote(NUM_SOLICITUDES)

    print(f"\n  {'PID':<5} {'Nombre':<30} {'Burst':>5} {'Págs':>5} "
          f"{'Llegada':>7} {'Prio':>4} {'Recurso':<20}")
    print("  " + "─" * 80)
    for s in solicitudes:
        recurso = getattr(s, '_recurso_principal', '-')
        print(f"  {s.pid:<5} {s.nombre:<30} {s.tiempo_burst:>5} "
              f"{s.num_paginas:>5} {s.tiempo_llegada:>7} {s.prioridad:>4} {recurso:<20}")

    # ── Ejecutar simulación completa ──────────
    planificador = PlanificadorRoundRobin(quantum=QUANTUM, num_marcos=NUM_MARCOS)
    planificador.ejecutar(solicitudes, velocidad=VELOCIDAD)

    # ── Estado final de memoria ───────────────
    print("\n  ESTADO FINAL DE MEMORIA:")
    planificador.gestor_mem.mostrar_estado_completo()

    # ── Estado final de semáforos ─────────────
    planificador.gestor_sem.mostrar_estado()

    # ── Mostrar contenido de un archivo de resultado ──
    archivos = list(planificador.sistema_arch.archivos.keys())
    if archivos:
        planificador.mostrar_contenido_archivo(archivos[0])

    print("\n" + "═" * 75)
    print("----------MODULOS UTILIZADOS-----------------")
    print("  Procesos · Round Robin · Semáforos · Paginación ·")
    print("  LRU · Memoria Virtual · Sistema de Archivos · FCFS · SSTF")
    print("═" * 75 + "\n")


if __name__ == "__main__":
    main()