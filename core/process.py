# dataclass genera el inicializador de esta clase a partir de sus campos.
# field permite personalizar como se inicializan algunos campos.
from dataclasses import dataclass, field
# datetime permite guardar la fecha y hora de creacion del proceso.
from datetime import datetime
# Enum permite definir un conjunto fijo de estados y causas de terminacion.
from enum import Enum


class ProcessState(Enum):
    NEW = "Nuevo"
    READY = "Listo"
    RUNNING = "Ejecutando"
    WAITING = "Esperando"
    SUSPENDED = "Suspendido"
    TERMINATED = "Terminado"


class ExitReason(Enum):
    NORMAL = "Terminación normal"
    ERROR = "Error"
    DEADLOCK = "Interbloqueo"
    USER_KILL = "Terminación por usuario"


_next_pid_value = 1


def _next_pid() -> int:
    # Como el simulador usa un solo hilo, basta con incrementar el contador.
    global _next_pid_value
    pid = _next_pid_value
    _next_pid_value += 1
    return pid


@dataclass
class ProcessControlBlock:
    # Estos campos se reciben al crear el proceso.
    name: str
    priority: int
    cpu_burst_ms: int
    memory_bytes: int
    # Estos campos se configuran automaticamente porque son datos que no se reciben al crear el proceso.
    pid: int = field(default_factory=_next_pid, init=False)
    state: ProcessState = field(default=ProcessState.NEW, init=False)
    remaining_cpu_ms: int = field(init=False)
    #default_factory=list es una forma sencilla de inicializar la lista vacia para cada instancia de PCB.
    assigned_resources: list[str] = field(default_factory=list)
    shared_region_id: int | None = field(default=None, init=False)
    shared_use_start_ms: int | None = field(default=None, init=False)
    shared_use_end_ms: int | None = field(default=None, init=False)
    shared_region_active: bool = field(default=False, init=False)
    memory_access_checked: bool = field(default=False, init=False)
    memory_access_offset_bytes: int | None = field(default=None, init=False)
    memory_access_address: int | None = field(default=None, init=False)
    memory_access_size_bytes: int | None = field(default=None, init=False)
    message_recipient_pid: int | None = field(default=None, init=False)
    message_content: str | None = field(default=None, init=False)
    message_after_cpu_ms: int | None = field(default=None, init=False)
    message_sent: bool = field(default=False, init=False)
    #default_factory=datetime.now, permite inicializar la fecha y hora de creacion del proceso con el momento actual.
    created_at: datetime = field(default_factory=datetime.now, init=False)
    exit_reason: ExitReason | None = field(default=None, init=False)
    termination_detail: str | None = field(default=None, init=False)

    # dataclass llama este metodo despues de crear el objeto; aqui validamos
    # los datos porque dataclass no comprueba por si solo sus valores.
    def __post_init__(self) -> None:
        self.remaining_cpu_ms = self.cpu_burst_ms
        if not self.name.strip():
            raise ValueError("ERROR: nombre del proceso no puede estar vacío.")
        if not 0 <= self.priority <= 9:
            raise ValueError("ERROR: La prioridad debe estar entre 0 y 9.")
        if self.cpu_burst_ms <= 0:
            raise ValueError("ERROR: La ráfaga de CPU debe ser mayor que cero.")
        if self.memory_bytes <= 0:
            raise ValueError("ERROR: La memoria solicitada debe ser mayor que cero.")

    def configure_shared_memory_use(
        self,
        region_id: int,
        start_ms: int,
        end_ms: int,
    ) -> None:
        """Asocia una region y valida el intervalo de CPU que el proceso la usara."""
        if region_id <= 0:
            raise ValueError("El ID de la region debe ser mayor que cero.")
        if self.shared_region_id is not None:
            raise ValueError("El proceso ya tiene una region compartida asociada.")
        if start_ms < 0 or end_ms <= start_ms:
            raise ValueError("El intervalo debe tener inicio >= 0 y fin posterior.")
        if end_ms > self.cpu_burst_ms:
            raise ValueError(
                "El fin del intervalo no puede superar la duracion del proceso."
            )

        self.shared_region_id = region_id
        self.shared_use_start_ms = start_ms
        self.shared_use_end_ms = end_ms

    def configure_memory_access(
        self,
        offset_bytes: int,
        size_bytes: int,
    ) -> None:
        """Configura la posicion inicial y el tamano del acceso privado."""
        if self.memory_access_size_bytes is not None:
            raise ValueError("El acceso a memoria del proceso ya esta configurado.")
        if size_bytes <= 0:
            raise ValueError("El acceso debe solicitar al menos un byte.")
        self.memory_access_offset_bytes = offset_bytes
        self.memory_access_size_bytes = size_bytes

    def configure_scheduled_message(
        self,
        recipient_pid: int,
        content: str,
        after_cpu_ms: int,
    ) -> None:
        """Programa un mensaje para un instante de CPU acumulada."""
        if self.message_recipient_pid is not None:
            raise ValueError("El proceso ya tiene un mensaje programado.")
        if recipient_pid <= 0:
            raise ValueError("El PID destinatario debe ser mayor que cero.")
        if not content.strip():
            raise ValueError("El contenido del mensaje no puede estar vacio.")
        if not 0 < after_cpu_ms <= self.cpu_burst_ms:
            raise ValueError(
                "El instante de envio debe estar entre 1 ms y la duracion "
                "total del proceso."
            )
        self.message_recipient_pid = recipient_pid
        self.message_content = content.strip()
        self.message_after_cpu_ms = after_cpu_ms

    #esta funcion permite cambiar el estado del proceso, validando que la transicion sea valida.
    def transition(self, next_state: ProcessState) -> None:
        valid_transitions = {
            ProcessState.NEW: {
                ProcessState.READY,
                ProcessState.WAITING,
                ProcessState.SUSPENDED,
                ProcessState.TERMINATED,
            },
            ProcessState.READY: {
                ProcessState.RUNNING,
                ProcessState.WAITING,
                ProcessState.SUSPENDED,
                ProcessState.TERMINATED,
            },
            ProcessState.RUNNING: {
                ProcessState.READY,
                ProcessState.WAITING,
                ProcessState.TERMINATED,
            },
            ProcessState.WAITING: {
                ProcessState.READY,
                ProcessState.SUSPENDED,
                ProcessState.TERMINATED,
            },
            ProcessState.SUSPENDED: {
                ProcessState.READY,
                ProcessState.WAITING,
                ProcessState.TERMINATED,
            },
            ProcessState.TERMINATED: set(),
        }

        if next_state not in valid_transitions[self.state]:
            raise ValueError(
                f"Transición no válida: {self.state.value} -> {next_state.value}."
            )

        self.state = next_state
    #Esta funcion permite terminar el proceso, y guardar la razon de terminacion y el detalle si es necesario.
    def terminate(
        self,
        reason: ExitReason,
        detail: str | None = None,
    ) -> None:
        if self.state is ProcessState.TERMINATED:
            raise ValueError("El proceso ya está terminado.")
        if reason is ExitReason.ERROR and not detail:
            raise ValueError("Debes indicar el detalle de la terminación por error.")

        self.transition(ProcessState.TERMINATED)
        self.exit_reason = reason
        self.termination_detail = detail