from collections import deque
from dataclasses import dataclass
from enum import Enum

from core.event_log import EventLogger
from core.process import (
    ExitReason,
    ProcessControlBlock,
    ProcessState,
)
from core.resource import MemoryAccessViolation, ResourcePool
from core.shared_memory import SharedMemoryManager
from ipc.channel import Message, MessageChannel


class SchedulingAlgorithm(Enum):
    FCFS = "FCFS"
    # SJF elige la rafaga restante mas corta y no interrumpe una ejecucion.
    SJF = "SJF"
    ROUND_ROBIN = "Round Robin"
    # Prioridad detiene una rafaga al llegar un proceso para revisar prioridades.
    PRIORITY = "Prioridad apropiativa"


@dataclass(frozen=True)
class ExecutionSlice:
    process: ProcessControlBlock
    executed_ms: int
    completed: bool
    interrupted_by_arrival: bool = False
    blocked_process_pids: tuple[int, ...] = ()
    memory_access_attempted: bool = False
    memory_access_valid: bool | None = None
    memory_access_address: int | None = None
    received_messages: tuple[Message, ...] = ()
    sent_message: Message | None = None
    message_rejection: str | None = None
    shared_region_id: int | None = None
    shared_region_name: str | None = None
    shared_use_start_ms: int | None = None
    shared_use_end_ms: int | None = None
    shared_memory_used_ms: int = 0


class Scheduler:
    def __init__(
        self,
        algorithm: SchedulingAlgorithm,
        quantum_ms: int | None = None,
        event_logger: EventLogger | None = None,
    ) -> None:
        if algorithm is SchedulingAlgorithm.ROUND_ROBIN:
            if quantum_ms is None or quantum_ms <= 0:
                raise ValueError("Round Robin requiere un quantum mayor que cero.")
        elif algorithm is SchedulingAlgorithm.FCFS:
            if quantum_ms is not None:
                raise ValueError("FCFS no utiliza quantum.")
        elif algorithm in {
            SchedulingAlgorithm.SJF,
            SchedulingAlgorithm.PRIORITY,
        }:
            if quantum_ms is not None:
                raise ValueError("Este algoritmo no utiliza quantum.")
        else:
            raise ValueError("Algoritmo de planificacion no valido.")

        # El algoritmo se fija al crear el planificador y no cambia durante
        # esta ejecucion del simulador.
        self.algorithm = algorithm
        self.quantum_ms = quantum_ms
        self.ready_queue: deque[ProcessControlBlock] = deque()
        self.current_time_ms = 0
        self.pending_arrivals: list[tuple[int, int, ProcessControlBlock]] = []
        self._arrival_sequence = 0
        self._continuation_pid: int | None = None
        self.memory_waiting_processes: dict[int, ProcessControlBlock] = {}
        self.suspended_pending_processes: dict[int, ProcessControlBlock] = {}
        self.shared_memory_manager: SharedMemoryManager | None = None
        self.waiting_processes: dict[int, ProcessControlBlock] = {}
        self.last_blocked_pids: tuple[int, ...] = ()
        self.event_logger = event_logger
        self.message_channel = MessageChannel(event_logger)
        self._registered_processes: dict[int, ProcessControlBlock] = {}
        self._sync_log_time()

    @property
    def has_work(self) -> bool:
        """Indica si hay procesos ejecutables o pendientes de admision."""
        return bool(
            self.ready_queue
            or self.pending_arrivals
            or self.memory_waiting_processes
        )

    @property
    def has_execution_work(self) -> bool:
        """Indica si una llegada o un proceso listo puede avanzar el reloj."""
        return bool(self.ready_queue or self.pending_arrivals)

    @property
    def has_pending_programs(self) -> bool:
        """Indica si hay programas cuya llegada o admision de RAM esta pendiente."""
        return bool(
            any(
                process.state is not ProcessState.TERMINATED
                for _, _, process in self.pending_arrivals
            )
            or any(
                process.state is not ProcessState.TERMINATED
                for process in self.memory_waiting_processes.values()
            )
            or any(
                process.state is not ProcessState.TERMINATED
                for process in self.suspended_pending_processes.values()
            )
        )

    def schedule_arrival(
        self,
        process: ProcessControlBlock,
        arrival_time_ms: int,
    ) -> None:
        """Programa un proceso para que llegue en un instante del reloj virtual."""
        if process.state is not ProcessState.NEW:
            raise ValueError("Solo se pueden programar procesos nuevos.")
        if arrival_time_ms < self.current_time_ms:
            raise ValueError("La llegada no puede ser anterior al reloj actual.")
        if any(
            queued.pid == process.pid
            for queued in self.ready_queue
        ) or any(
            scheduled.pid == process.pid
            for _, _, scheduled in self.pending_arrivals
        ):
            raise ValueError("El proceso ya está en la cola o tiene llegada programada.")

        # La secuencia conserva el orden de entrada si dos procesos llegan juntos.
        self.pending_arrivals.append(
            (arrival_time_ms, self._arrival_sequence, process)
        )
        self._registered_processes[process.pid] = process
        self._arrival_sequence += 1
        self.pending_arrivals.sort(key=lambda arrival: (arrival[0], arrival[1]))
        self._record_event(
            "PROCESS_ARRIVAL_SCHEDULED",
            process,
            {
                "arrival_time_ms": arrival_time_ms,
                "delay_ms": arrival_time_ms - self.current_time_ms,
            },
        )

    def admit_due_arrivals(self) -> list[ProcessControlBlock]:
        """Retira las llegadas cuyo instante ya alcanzó el reloj virtual."""
        due_processes = []
        while (
            self.pending_arrivals
            and self.pending_arrivals[0][0] <= self.current_time_ms
        ):
            _, _, process = self.pending_arrivals.pop(0)
            due_processes.append(process)
            self._record_event(
                "PROCESS_ARRIVED",
                process,
                {"arrival_time_ms": self.current_time_ms},
            )
        return due_processes

    def admit_arrived_process(
        self,
        process: ProcessControlBlock,
    ) -> bool | None:
        """Asigna RAM al llegar; si no cabe, conserva el proceso esperando."""
        self._registered_processes[process.pid] = process
        resources = self._get_resources()
        if not self._process_can_ever_fit(process):
            details = self._impossible_memory_request_details(process)
            self._record_event(
                "PROCESS_IMPOSSIBLE_MEMORY_REQUEST",
                process,
                details,
            )
            self.terminate_process(
                process,
                ExitReason.ERROR,
                detail=details["reason"],
            )
            return None
        if not resources.has_contiguous_free_block(process.memory_bytes):
            self._transition_process(process, ProcessState.WAITING)
            self.memory_waiting_processes[process.pid] = process
            self._record_event(
                "PROCESS_WAITING_FOR_MEMORY",
                process,
                {
                    "size_bytes": process.memory_bytes,
                    "reason": self.memory_wait_reason(process),
                },
            )
            return False

        resources.request_memory(process)
        self.enqueue(process)
        return True

    def retry_memory_waiting(self) -> list[ProcessControlBlock]:
        """Admite procesos en espera de RAM cuando First Fit encuentra espacio."""
        resources = self._get_resources()
        admitted = []
        for process in tuple(self.memory_waiting_processes.values()):
            if not resources.has_contiguous_free_block(process.memory_bytes):
                continue
            resources.request_memory(process)
            self.memory_waiting_processes.pop(process.pid)
            self._transition_process(process, ProcessState.READY)
            self.enqueue(process)
            self._record_event(
                "PROCESS_ADMITTED_AFTER_MEMORY_WAIT",
                process,
                {"size_bytes": process.memory_bytes},
            )
            admitted.append(process)
        return admitted

    def _get_resources(self) -> ResourcePool:
        if self.shared_memory_manager is None:
            raise RuntimeError("No se inicializo el administrador de regiones.")
        return self.shared_memory_manager.resources

    def memory_wait_reason(self, process: ProcessControlBlock) -> str:
        manager = self.shared_memory_manager
        if manager is None:
            raise RuntimeError("No se inicializo el administrador de regiones.")
        resources = manager.resources
        shared_size = 0
        if process.shared_region_id is not None:
            region = manager.regions.get(process.shared_region_id)
            if region is None:
                raise RuntimeError("El proceso referencia una region inexistente.")
            shared_size = region.size_bytes
        if process.memory_bytes + shared_size > resources.memory_bytes_total:
            return "requested memory exceeds total RAM capacity"
        return "no contiguous free block"

    def _process_can_ever_fit(self, process: ProcessControlBlock) -> bool:
        manager = self.shared_memory_manager
        if manager is None:
            raise RuntimeError("No se inicializo el administrador de regiones.")
        shared_size = 0
        if process.shared_region_id is not None:
            region = manager.regions.get(process.shared_region_id)
            if region is None:
                raise RuntimeError("El proceso referencia una region inexistente.")
            shared_size = region.size_bytes
        return (
            process.memory_bytes + shared_size
            <= manager.resources.memory_bytes_total
        )

    def _impossible_memory_request_details(
        self,
        process: ProcessControlBlock,
    ) -> dict[str, int | str]:
        manager = self.shared_memory_manager
        if manager is None:
            raise RuntimeError("No se inicializo el administrador de regiones.")
        shared_size = 0
        if process.shared_region_id is not None:
            region = manager.regions.get(process.shared_region_id)
            if region is None:
                raise RuntimeError("El proceso referencia una region inexistente.")
            shared_size = region.size_bytes
        requested_total = process.memory_bytes + shared_size
        capacity = manager.resources.memory_bytes_total
        return {
            "requested_private_bytes": process.memory_bytes,
            "requested_shared_bytes": shared_size,
            "total_requested_bytes": requested_total,
            "ram_capacity_bytes": capacity,
            "reason": (
                "Solicitud imposible: la memoria solicitada "
                f"({requested_total} bytes) supera la RAM total "
                f"({capacity} bytes)."
            ),
        }

    def advance_to_next_arrival(self) -> int:
        """Avanza el reloj virtual hasta la siguiente llegada si el CPU está ocioso."""
        if self.ready_queue or not self.pending_arrivals:
            raise RuntimeError("No se puede avanzar: no hay una llegada futura pendiente.")

        next_arrival_ms = self.pending_arrivals[0][0]
        elapsed_ms = next_arrival_ms - self.current_time_ms
        self.current_time_ms = next_arrival_ms
        self._sync_log_time()
        return elapsed_ms

    def has_higher_priority_waiting(self, priority: int) -> bool:
        """Comprueba si un proceso nuevo puede apropiarse del CPU actual."""
        return any(process.priority < priority for process in self.ready_queue)

    def enqueue(self, process: ProcessControlBlock) -> None:
        self._registered_processes[process.pid] = process
        if process.state is ProcessState.NEW:
            self._transition_process(process, ProcessState.READY)
        elif process.state is not ProcessState.READY:
            raise ValueError("Solo se pueden encolar procesos nuevos o listos.")

        if any(queued.pid == process.pid for queued in self.ready_queue):
            raise ValueError("El proceso ya está en la cola de listos.")
        self.ready_queue.append(process)

    def remove_process(self, process: ProcessControlBlock) -> bool:
        """Retira un proceso de listos o de las llegadas programadas."""
        was_queued = any(
            queued.pid == process.pid for queued in self.ready_queue
        )
        self.ready_queue = deque(
            queued
            for queued in self.ready_queue
            if queued.pid != process.pid
        )

        pending_count = len(self.pending_arrivals)
        self.pending_arrivals = [
            arrival
            for arrival in self.pending_arrivals
            if arrival[2].pid != process.pid
        ]
        was_memory_waiting = (
            self.memory_waiting_processes.pop(process.pid, None) is not None
        )
        self.suspended_pending_processes.pop(process.pid, None)
        return (
            was_queued
            or len(self.pending_arrivals) < pending_count
            or was_memory_waiting
        )

    def suspend_process(self, process: ProcessControlBlock) -> None:
        """Suspende procesos listos o pendientes y pausa su admision."""
        was_scheduled = any(
            arrival[2].pid == process.pid
            for arrival in self.pending_arrivals
        )
        was_waiting_for_memory = process.pid in self.memory_waiting_processes
        self.remove_process(process)
        if self._continuation_pid == process.pid:
            self._continuation_pid = None
        if process.state is ProcessState.WAITING:
            if self.shared_memory_manager is not None:
                self.shared_memory_manager.cancel_wait(process)
            self.waiting_processes.pop(process.pid, None)
        if process.state not in {
            ProcessState.NEW,
            ProcessState.READY,
            ProcessState.WAITING,
        }:
            raise ValueError(
                "Solo se pueden suspender procesos nuevos, listos o en espera."
            )
        if process.state is ProcessState.NEW and not was_scheduled:
            raise ValueError("El proceso nuevo no tiene una llegada pendiente.")
        self._transition_process(process, ProcessState.SUSPENDED)
        if was_scheduled or was_waiting_for_memory:
            self.suspended_pending_processes[process.pid] = process
            self._record_event(
                "PROCESS_PENDING_ADMISSION_SUSPENDED",
                process,
                {"was_waiting_for_memory": was_waiting_for_memory},
            )

    def resume_process(self, process: ProcessControlBlock) -> None:
        """Reanuda procesos; los suspendidos antes de RAM intentan entrar ahora."""
        if process.state is not ProcessState.SUSPENDED:
            raise ValueError("Solo se pueden reanudar procesos suspendidos.")
        if process.pid in self.suspended_pending_processes:
            self.suspended_pending_processes.pop(process.pid)
            resources = self._get_resources()
            if not self._process_can_ever_fit(process):
                details = self._impossible_memory_request_details(process)
                self._record_event(
                    "PROCESS_IMPOSSIBLE_MEMORY_REQUEST",
                    process,
                    details,
                )
                self.terminate_process(
                    process,
                    ExitReason.ERROR,
                    detail=details["reason"],
                )
                return
            if not resources.has_contiguous_free_block(process.memory_bytes):
                self._transition_process(process, ProcessState.WAITING)
                self.memory_waiting_processes[process.pid] = process
                self._record_event(
                    "PROCESS_PENDING_ADMISSION_RESUMED",
                    process,
                    {"admitted_immediately": False},
                )
                self._record_event(
                    "PROCESS_WAITING_FOR_MEMORY",
                    process,
                    {
                        "size_bytes": process.memory_bytes,
                        "reason": self.memory_wait_reason(process),
                    },
                )
                return
            resources.request_memory(process)
            self._record_event(
                "PROCESS_PENDING_ADMISSION_RESUMED",
                process,
                {"admitted_immediately": True},
            )
        self._transition_process(process, ProcessState.READY)
        self.enqueue(process)

    def terminate_process(
        self,
        process: ProcessControlBlock,
        reason: ExitReason,
        detail: str | None = None,
    ) -> None:
        """Retira y termina un proceso, liberando su region si la tenia."""
        self.remove_process(process)
        if self._continuation_pid == process.pid:
            self._continuation_pid = None
        if process.state is ProcessState.WAITING:
            if self.shared_memory_manager is not None:
                self.shared_memory_manager.cancel_wait(process)
            self.waiting_processes.pop(process.pid, None)
        previous_state = process.state
        process.terminate(reason, detail)
        self._record_event(
            "PROCESS_STATE_CHANGED",
            process,
            {"from": previous_state.value, "to": process.state.value},
        )
        self._record_event(
            "PROCESS_TERMINATED",
            process,
            {
                "reason": reason.value,
                "detail": detail,
                "termination_type": (
                    "forced"
                    if reason is ExitReason.USER_KILL
                    else "error"
                    if reason is ExitReason.ERROR
                    else "normal"
                ),
            },
        )
        self.detach_shared_process(process)

    def detach_shared_process(self, process: ProcessControlBlock) -> None:
        """Desasocia al proceso y despierta a quien reciba su bloqueo."""
        if (
            process.shared_region_id is not None
            and self.shared_memory_manager is not None
        ):
            next_pid = self.shared_memory_manager.detach_process(process)
            self._wake_waiting_process(next_pid)

    def _wake_waiting_process(self, process_pid: int | None) -> None:
        if process_pid is None:
            return
        process = self.waiting_processes.pop(process_pid, None)
        if process is not None and process.state is ProcessState.WAITING:
            self._transition_process(process, ProcessState.READY)
            self.enqueue(process)

    def block_for_shared_memory(self, process: ProcessControlBlock) -> None:
        """Pone un proceso listo o en ejecucion en espera por la region compartida."""
        if process.shared_region_id is None:
            raise ValueError("El proceso no tiene region compartida asociada.")
        if process.state not in {ProcessState.READY, ProcessState.RUNNING}:
            raise ValueError("El proceso debe estar listo o en ejecucion para esperar.")
        self.remove_process(process)
        self._transition_process(process, ProcessState.WAITING)
        self.waiting_processes[process.pid] = process

    def run_next(self) -> ExecutionSlice | None:
        self.last_blocked_pids = ()
        if not self.ready_queue:
            return None
        execution = self._run_algorithm_once()
        if execution.process.state is ProcessState.WAITING:
            self.last_blocked_pids = (execution.process.pid,)
        return execution

    def _run_algorithm_once(self) -> ExecutionSlice:
        """Despacha el metodo especifico del algoritmo activo."""
        if self.algorithm is SchedulingAlgorithm.FCFS:
            return self._run_fcfs()
        if self.algorithm is SchedulingAlgorithm.SJF:
            return self._run_sjf()
        if self.algorithm is SchedulingAlgorithm.ROUND_ROBIN:
            return self._run_round_robin()
        if self.algorithm is SchedulingAlgorithm.PRIORITY:
            return self._run_priority()
        raise ValueError("Algoritmo de planificacion no valido.")

    def _run_fcfs(self) -> ExecutionSlice:
        """Ejecuta completa la rafaga del proceso que lleva mas tiempo listo."""
        process = self._take_continuation_or_next()
        executed_ms, interrupted = self._slice_until_arrival(
            process.remaining_cpu_ms,
            process.remaining_cpu_ms,
        )
        return self._execute_process(process, executed_ms, interrupted)

    def _run_sjf(self) -> ExecutionSlice:
        """Ejecuta completa la rafaga mas corta entre los procesos listos."""
        if self._continuation_pid is not None:
            process = self._take_continuation_or_next()
        else:
            selected_index = min(
                range(len(self.ready_queue)),
                key=lambda index: self.ready_queue[index].remaining_cpu_ms,
            )
            process = self.ready_queue[selected_index]
            del self.ready_queue[selected_index]
        executed_ms, interrupted = self._slice_until_arrival(
            process.remaining_cpu_ms,
            process.remaining_cpu_ms,
        )
        execution = self._execute_process(process, executed_ms, interrupted)
        if interrupted and process.state is ProcessState.READY:
            self._continuation_pid = process.pid
        return execution

    def _run_round_robin(self) -> ExecutionSlice:
        """Ejecuta al primero de la cola hasta el quantum o su terminacion."""
        process = self.ready_queue.popleft()
        executed_ms = min(self.quantum_ms, process.remaining_cpu_ms)
        executed_ms, interrupted = self._slice_until_arrival(
            executed_ms,
            process.remaining_cpu_ms,
        )
        return self._execute_process(process, executed_ms, interrupted)

    def _run_priority(self) -> ExecutionSlice:
        """Ejecuta el proceso mas prioritario hasta terminar o llegar otro."""
        selected_index = min(
            range(len(self.ready_queue)),
            key=lambda index: self.ready_queue[index].priority,
        )
        process = self.ready_queue[selected_index]
        del self.ready_queue[selected_index]

        executed_ms, interrupted_by_arrival = self._slice_until_arrival(
            process.remaining_cpu_ms,
            process.remaining_cpu_ms,
        )
        return self._execute_process(
            process,
            executed_ms,
            interrupted_by_arrival,
        )

    def _slice_until_arrival(
        self,
        requested_ms: int,
        remaining_cpu_ms: int,
    ) -> tuple[int, bool]:
        if not self.pending_arrivals:
            return requested_ms, False
        until_arrival_ms = self.pending_arrivals[0][0] - self.current_time_ms
        if until_arrival_ms <= 0:
            raise RuntimeError("Primero deben admitirse las llegadas pendientes.")
        executed_ms = min(requested_ms, until_arrival_ms)
        interrupted = (
            remaining_cpu_ms > executed_ms
            and executed_ms == until_arrival_ms
        )
        return executed_ms, interrupted

    def _take_continuation_or_next(self) -> ProcessControlBlock:
        if self._continuation_pid is not None:
            continuation_pid = self._continuation_pid
            self._continuation_pid = None
            for index, process in enumerate(self.ready_queue):
                if process.pid == continuation_pid:
                    del self.ready_queue[index]
                    return process
        return self.ready_queue.popleft()

    def _execute_process(
        self,
        process: ProcessControlBlock,
        executed_ms: int,
        interrupted_by_arrival: bool = False,
    ) -> ExecutionSlice:
        """Actualiza el reloj, la rafaga y el estado comun a todo algoritmo."""
        self._record_event(
            "PROCESS_DISPATCHED",
            process,
            {"algorithm": self.algorithm.value},
        )
        self._transition_process(process, ProcessState.RUNNING)
        received_messages = self.message_channel.receive_all(
            process,
            self.current_time_ms,
        )
        access_attempted = False
        access_valid: bool | None = None
        access_address: int | None = None
        shared_region_id = process.shared_region_id
        shared_use_start_ms = process.shared_use_start_ms
        shared_use_end_ms = process.shared_use_end_ms
        shared_region_name = None
        shared_memory_used_ms = 0
        if shared_region_id is not None and self.shared_memory_manager is not None:
            region = self.shared_memory_manager.regions.get(shared_region_id)
            if region is not None:
                shared_region_name = region.name
        if (
            process.memory_access_size_bytes is not None
            and not process.memory_access_checked
        ):
            manager = self.shared_memory_manager
            if manager is None:
                raise RuntimeError(
                    "El proceso solicita acceso a memoria sin administrador "
                    "de recursos asociado."
                )
            access_size = process.memory_access_size_bytes
            if access_size is None:
                raise RuntimeError("Falta configurar el tamano del acceso a memoria.")
            access_attempted = True
            access_address = manager.resources.get_process_memory_access_address(
                process,
            )
            process.memory_access_address = access_address
            process.memory_access_checked = True
            try:
                manager.resources.validate_memory_access(
                    process,
                    access_address,
                    access_size,
                    private_only=True,
                )
            except MemoryAccessViolation as error:
                detail = (
                    f"Acceso automatico de {access_size} B desde la posicion "
                    f"relativa {process.memory_access_offset_bytes} B "
                    f"(direccion fisica {access_address} B), fuera de los "
                    f"{process.memory_bytes} B asignados: {error}"
                )
                previous_state = process.state
                process.terminate(ExitReason.ERROR, detail)
                self._record_event(
                    "PROCESS_STATE_CHANGED",
                    process,
                    {"from": previous_state.value, "to": process.state.value},
                )
                self._record_event(
                    "PROCESS_TERMINATED",
                    process,
                    {
                        "reason": ExitReason.ERROR.value,
                        "detail": detail,
                        "termination_type": "error",
                    },
                )
                self.detach_shared_process(process)
                return ExecutionSlice(
                    process=process,
                    executed_ms=0,
                    completed=True,
                    interrupted_by_arrival=interrupted_by_arrival,
                    memory_access_attempted=True,
                    memory_access_valid=False,
                    memory_access_address=access_address,
                    received_messages=received_messages,
                    shared_region_id=shared_region_id,
                    shared_region_name=shared_region_name,
                    shared_use_start_ms=shared_use_start_ms,
                    shared_use_end_ms=shared_use_end_ms,
                )
            access_valid = True

        remaining_slice_ms = executed_ms
        actually_executed_ms = 0
        blocked = False

        if process.shared_region_id is not None:
            manager = self.shared_memory_manager
            if manager is None:
                raise RuntimeError(
                    "El proceso usa memoria compartida sin administrador asociado."
                )

            elapsed_cpu_ms = process.cpu_burst_ms - process.remaining_cpu_ms
            start_ms = process.shared_use_start_ms
            end_ms = process.shared_use_end_ms
            if start_ms is None or end_ms is None:
                raise RuntimeError("Falta configurar el intervalo compartido.")

            if not process.shared_region_active and elapsed_cpu_ms < start_ms:
                before_region_ms = min(
                    remaining_slice_ms,
                    start_ms - elapsed_cpu_ms,
                )
                actually_executed_ms += before_region_ms
                remaining_slice_ms -= before_region_ms
                elapsed_cpu_ms += before_region_ms

            if (
                not process.shared_region_active
                and elapsed_cpu_ms == start_ms
                and remaining_slice_ms > 0
            ):
                self._sync_log_time(
                    self.current_time_ms + actually_executed_ms
                )
                if not manager.try_acquire(process):
                    self.block_for_shared_memory(process)
                    blocked = True
                else:
                    process.shared_region_active = True

            if not blocked and process.shared_region_active:
                within_region_ms = min(
                    remaining_slice_ms,
                    end_ms - elapsed_cpu_ms,
                )
                actually_executed_ms += within_region_ms
                remaining_slice_ms -= within_region_ms
                elapsed_cpu_ms += within_region_ms
                shared_memory_used_ms = within_region_ms

                if elapsed_cpu_ms >= end_ms:
                    self._sync_log_time(
                        self.current_time_ms + actually_executed_ms
                    )
                    next_pid = manager.release_access(process)
                    self._wake_waiting_process(next_pid)

            if not blocked and remaining_slice_ms > 0:
                actually_executed_ms += remaining_slice_ms

        else:
            actually_executed_ms = remaining_slice_ms

        sent_message = None
        message_rejection = None
        send_at_cpu_ms = process.message_after_cpu_ms
        cpu_time_before_slice = process.cpu_burst_ms - process.remaining_cpu_ms
        cpu_time_after_slice = cpu_time_before_slice + actually_executed_ms
        self._record_cpu_execution(process, actually_executed_ms)
        if (
            send_at_cpu_ms is not None
            and not process.message_sent
            and cpu_time_before_slice < send_at_cpu_ms <= cpu_time_after_slice
        ):
            recipient_pid = process.message_recipient_pid
            if recipient_pid is None or process.message_content is None:
                raise RuntimeError("La configuracion del mensaje esta incompleta.")
            recipient = self._registered_processes.get(recipient_pid)
            send_time_ms = self.current_time_ms - (
                cpu_time_after_slice - send_at_cpu_ms
            )
            sent_message, message_rejection = self.message_channel.send(
                process,
                recipient,
                process.message_content,
                send_time_ms,
                send_at_cpu_ms,
            )
            process.message_sent = True
        completed = process.remaining_cpu_ms == 0

        if completed:
            previous_state = process.state
            process.terminate(ExitReason.NORMAL)
            self._record_event(
                "PROCESS_STATE_CHANGED",
                process,
                {"from": previous_state.value, "to": process.state.value},
            )
            self._record_event(
                "PROCESS_TERMINATED",
                process,
                {
                    "reason": ExitReason.NORMAL.value,
                    "termination_type": "normal",
                },
            )
            self.detach_shared_process(process)
        elif not blocked:
            self._transition_process(process, ProcessState.READY)
            if self.algorithm is SchedulingAlgorithm.PRIORITY:
                # El proceso conserva su lugar ante prioridades iguales;
                # una prioridad mas alta se selecciona antes en el turno siguiente.
                self.ready_queue.appendleft(process)
            else:
                self.ready_queue.append(process)
            if (
                interrupted_by_arrival
                and self.algorithm is SchedulingAlgorithm.FCFS
            ):
                self._continuation_pid = process.pid

        return ExecutionSlice(
            process=process,
            executed_ms=actually_executed_ms,
            completed=completed,
            interrupted_by_arrival=interrupted_by_arrival,
            blocked_process_pids=(process.pid,) if blocked else (),
            memory_access_attempted=access_attempted,
            memory_access_valid=access_valid,
            memory_access_address=access_address,
            received_messages=received_messages,
            sent_message=sent_message,
            message_rejection=message_rejection,
            shared_region_id=shared_region_id,
            shared_region_name=shared_region_name,
            shared_use_start_ms=shared_use_start_ms,
            shared_use_end_ms=shared_use_end_ms,
            shared_memory_used_ms=shared_memory_used_ms,
        )

    def _record_cpu_execution(
        self,
        process: ProcessControlBlock,
        executed_ms: int,
    ) -> int:
        """Actualiza el tiempo restante y el reloj con el CPU realmente usado."""
        process.remaining_cpu_ms -= executed_ms
        self.current_time_ms += executed_ms
        self._sync_log_time()
        return executed_ms

    def _transition_process(
        self,
        process: ProcessControlBlock,
        next_state: ProcessState,
    ) -> None:
        previous_state = process.state
        process.transition(next_state)
        self._record_event(
            "PROCESS_STATE_CHANGED",
            process,
            {"from": previous_state.value, "to": next_state.value},
        )

    def record_event(
        self,
        event: str,
        process: ProcessControlBlock | None = None,
        details: dict[str, object] | None = None,
    ) -> None:
        """Registra un evento publico usando el tiempo actual del planificador."""
        self._record_event(event, process, details)

    def _record_event(
        self,
        event: str,
        process: ProcessControlBlock | None = None,
        details: dict[str, object] | None = None,
    ) -> None:
        if self.event_logger is not None:
            self.event_logger.record(
                event,
                simulation_time_ms=self.current_time_ms,
                process=process,
                details=details,
            )

    def _sync_log_time(self, time_ms: int | None = None) -> None:
        if self.event_logger is not None:
            self.event_logger.set_simulation_time(
                self.current_time_ms if time_ms is None else time_ms
            )