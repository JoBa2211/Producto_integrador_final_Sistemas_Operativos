from dataclasses import dataclass

from core.event_log import EventLogger
from core.process import (
    ExitReason,
    ProcessControlBlock,
    ProcessState,
)
from core.resource import ResourcePool
from core.scheduler import ExecutionSlice, Scheduler
from core.shared_memory import SharedMemoryManager


@dataclass(frozen=True)
class ArrivalAdmission:
    process: ProcessControlBlock
    result: bool | None
    arrival_time_ms: int


@dataclass(frozen=True)
class TurnAttempt:
    idle_ms: int | None
    arrivals_before_execution: tuple[ArrivalAdmission, ...]
    arrivals_after_idle: tuple[ArrivalAdmission, ...]
    execution: ExecutionSlice | None
    continued_after_shared_wait: bool = False
    shared_memory_owner: str | None = None


@dataclass(frozen=True)
class ExecutionTurn:
    attempts: tuple[TurnAttempt, ...]

    @property
    def execution(self) -> ExecutionSlice | None:
        return self.attempts[-1].execution if self.attempts else None


@dataclass(frozen=True)
class TurnCompletion:
    memory_admitted: tuple[ProcessControlBlock, ...] = ()
    arrivals: tuple[ArrivalAdmission, ...] = ()


class Simulator:
    """Conecta los componentes principales de una ejecucion del simulador."""

    def __init__(self, scheduler: Scheduler) -> None:
        self.event_logger = scheduler.event_logger or EventLogger()
        self.scheduler = scheduler
        self.scheduler.event_logger = self.event_logger
        self.memory = ResourcePool(self.event_logger)
        self.shared_memory = SharedMemoryManager(self.memory)
        self.scheduler.shared_memory_manager = self.shared_memory
        self.processes: list[ProcessControlBlock] = []
        self.event_logger.set_simulation_time(self.scheduler.current_time_ms)
        self.event_logger.record(
            "SIMULATOR_STARTED",
            simulation_time_ms=self.scheduler.current_time_ms,
            details={
                "algorithm": self.scheduler.algorithm.value,
                "quantum_ms": self.scheduler.quantum_ms,
            },
        )

    def processes_available_for_management(
        self,
        action: str,
    ) -> list[ProcessControlBlock]:
        """Devuelve procesos compatibles con una accion de gestion."""
        allowed_states = {
            "suspend": {
                ProcessState.NEW,
                ProcessState.READY,
                ProcessState.WAITING,
            },
            "resume": {ProcessState.SUSPENDED},
            "terminate": set(ProcessState) - {ProcessState.TERMINATED},
        }
        if action not in allowed_states:
            raise ValueError(f"Accion de gestion no valida: {action}.")
        return [
            process
            for process in self.processes
            if process.state in allowed_states[action]
        ]

    def manage_process(
        self,
        action: str,
        process: ProcessControlBlock,
    ) -> tuple[str, list[ProcessControlBlock]]:
        """Ejecuta una accion de gestion y devuelve su resultado y admisiones."""
        if process not in self.processes:
            raise ValueError("El proceso no pertenece a este simulador.")
        if process not in self.processes_available_for_management(action):
            raise ValueError(
                f"El proceso no esta disponible para la accion '{action}'."
            )

        if action == "suspend":
            self.scheduler.suspend_process(process)
            status = (
                "suspended_pending"
                if process.pid in self.scheduler.suspended_pending_processes
                else "suspended"
            )
            return status, []

        if action == "resume":
            self.scheduler.resume_process(process)
            if process.state is ProcessState.READY:
                return "ready", []
            if process.state is ProcessState.WAITING:
                return "waiting_memory", []
            return "terminated", []

        self.scheduler.terminate_process(process, ExitReason.USER_KILL)
        if process.pid in self.memory.memory_allocations:
            self.memory.release_memory(process)
        return "terminated", self.scheduler.retry_memory_waiting()

    def create_process(
        self,
        name: str,
        priority: int,
        cpu_burst_ms: int,
        memory_bytes: int,
    ) -> ProcessControlBlock:
        """Crea un PCB nuevo sin registrarlo ni programar su llegada."""
        return ProcessControlBlock(
            name=name,
            priority=priority,
            cpu_burst_ms=cpu_burst_ms,
            memory_bytes=memory_bytes,
        )

    def register_process(
        self,
        process: ProcessControlBlock,
        delay_ms: int,
    ) -> tuple[ArrivalAdmission, ...]:
        """Registra un proceso configurado y programa su llegada."""
        if delay_ms < 0:
            raise ValueError("El retraso de llegada no puede ser negativo.")
        if process in self.processes:
            raise ValueError("El proceso ya pertenece a este simulador.")
        if process.state is not ProcessState.NEW:
            raise ValueError("Solo se pueden registrar procesos nuevos.")

        self.scheduler.record_event(
            "PROCESS_CREATED",
            process,
            {
                "priority": process.priority,
                "cpu_burst_ms": process.cpu_burst_ms,
                "memory_bytes": process.memory_bytes,
                "memory_access_offset_bytes": process.memory_access_offset_bytes,
                "memory_access_size_bytes": process.memory_access_size_bytes,
                "source": "manual",
            },
        )
        self.scheduler.schedule_arrival(
            process,
            self.scheduler.current_time_ms + delay_ms,
        )
        self.processes.append(process)
        return tuple(self._admit_due_arrivals())

    def abort_process_creation(
        self,
        process: ProcessControlBlock | None,
        error: ValueError,
    ) -> None:
        """Registra el fallo y limpia recursos de un proceso aún no registrado."""
        self.scheduler.record_event(
            "PROCESS_CREATION_FAILED",
            process,
            {"reason": str(error), "source": "manual"},
        )
        if process is None:
            return
        if process.pid in self.memory.memory_allocations:
            self.memory.release_memory(process)
        if process.shared_region_id is not None:
            self.scheduler.detach_shared_process(process)

    def admit_scheduled_arrivals(self) -> tuple[ArrivalAdmission, ...]:
        """Admite procesos cuya llegada ya alcanzo el reloj simulado."""
        return tuple(self._admit_due_arrivals())

    def prepare_demonstration(self) -> int:
        """Termina procesos y libera la RAM antes de una demostracion aislada."""
        active_processes = [
            process
            for process in self.processes
            if process.state is not ProcessState.TERMINATED
        ]
        self.scheduler.record_event(
            "DEMONSTRATION_RESET_STARTED",
            details={"process_count": len(active_processes)},
        )
        for process in active_processes:
            self.scheduler.terminate_process(
                process,
                ExitReason.USER_KILL,
                detail="Terminado para limpiar la RAM antes de una demostracion.",
            )
            if process.pid in self.memory.memory_allocations:
                self.memory.release_memory(process)

        if (
            self.scheduler.ready_queue
            or self.scheduler.pending_arrivals
            or self.scheduler.memory_waiting_processes
            or self.scheduler.suspended_pending_processes
            or self.scheduler.waiting_processes
        ):
            raise RuntimeError(
                "No se vaciaron las colas al limpiar los procesos "
                "para la demostracion."
            )
        if self.memory.memory_bytes_free != self.memory.memory_bytes_total:
            raise RuntimeError(
                "La RAM principal no quedo completamente libre antes "
                "de la demostracion."
            )

        self.scheduler.record_event(
            "DEMONSTRATION_RESET_COMPLETED",
            details={"released_process_count": len(active_processes)},
        )
        return len(active_processes)

    def cancel_demonstration(self) -> None:
        """Registra que el usuario cancelo la limpieza para una demostracion."""
        self.scheduler.record_event(
            "DEMONSTRATION_RESET_CANCELLED",
            details={"reason": "user declined"},
        )

    def create_demo_scheduler(self) -> Scheduler:
        """Crea un planificador aislado que comparte reloj y canales del simulador."""
        demo_scheduler = Scheduler(
            self.scheduler.algorithm,
            quantum_ms=self.scheduler.quantum_ms,
            event_logger=self.event_logger,
        )
        demo_scheduler.shared_memory_manager = self.shared_memory
        demo_scheduler.message_channel = self.scheduler.message_channel
        demo_scheduler.current_time_ms = self.scheduler.current_time_ms
        self.event_logger.set_simulation_time(demo_scheduler.current_time_ms)
        return demo_scheduler

    def finish_demonstration(self, demo_scheduler: Scheduler) -> None:
        """Conserva el avance del reloj virtual y registra el final de la demo."""
        self.scheduler.current_time_ms = demo_scheduler.current_time_ms
        self.event_logger.set_simulation_time(self.scheduler.current_time_ms)
        self.event_logger.record(
            "DEMONSTRATION_ENDED",
            simulation_time_ms=self.scheduler.current_time_ms,
            details={
                "final_ram_bytes_free": self.memory.memory_bytes_free,
            },
        )

    def execute_turn(self) -> ExecutionTurn:
        """Coordina llegadas, avance del reloj y ejecucion hasta completar un turno."""
        attempts = []
        while True:
            arrivals_before = self._admit_due_arrivals()
            idle_ms = None
            arrivals_after_idle: list[ArrivalAdmission] = []
            if not self.scheduler.ready_queue and self.scheduler.pending_arrivals:
                idle_ms = self.scheduler.advance_to_next_arrival()
                arrivals_after_idle = self._admit_due_arrivals()

            execution = self.scheduler.run_next()
            continued_after_shared_wait = bool(
                execution is not None
                and execution.process.state is ProcessState.WAITING
                and execution.executed_ms == 0
                and self.scheduler.has_work
            )
            attempts.append(
                TurnAttempt(
                    idle_ms,
                    tuple(arrivals_before),
                    tuple(arrivals_after_idle),
                    execution,
                    continued_after_shared_wait,
                    (
                        self._shared_memory_owner(execution.process)
                        if continued_after_shared_wait and execution is not None
                        else None
                    ),
                )
            )
            if execution is None:
                return ExecutionTurn(tuple(attempts))

            if continued_after_shared_wait:
                continue
            return ExecutionTurn(tuple(attempts))

    def finish_execution_turn(self, turn: ExecutionTurn) -> TurnCompletion:
        """Libera recursos y admite procesos al finalizar el turno ejecutado."""
        execution = turn.execution
        if execution is None:
            return TurnCompletion()

        if execution.completed:
            process = execution.process
            if process.pid in self.memory.memory_allocations:
                self.memory.release_memory(process)
            memory_admitted = tuple(self.scheduler.retry_memory_waiting())
            arrivals = tuple(self._admit_due_arrivals())
            return TurnCompletion(memory_admitted, arrivals)

        if execution.interrupted_by_arrival:
            return TurnCompletion(arrivals=tuple(self._admit_due_arrivals()))
        return TurnCompletion()

    def _admit_due_arrivals(self) -> list[ArrivalAdmission]:
        admissions = []
        for process in self.scheduler.admit_due_arrivals():
            result = self.scheduler.admit_arrived_process(process)
            admissions.append(
                ArrivalAdmission(
                    process,
                    result,
                    self.scheduler.current_time_ms,
                )
            )
        return admissions

    def _shared_memory_owner(self, process: ProcessControlBlock) -> str:
        manager = self.shared_memory
        region = (
            manager.regions.get(process.shared_region_id)
            if process.shared_region_id is not None
            else None
        )
        owner = (
            manager.processes.get(region.owner_pid)
            if region is not None
            else None
        )
        return (
            f"PID {owner.pid} ({owner.name})"
            if owner is not None
            else "otro proceso"
        )

    def close(self) -> None:
        """Registra el cierre de la ejecucion."""
        self.event_logger.set_simulation_time(self.scheduler.current_time_ms)
        self.event_logger.record(
            "SIMULATOR_CLOSED",
            simulation_time_ms=self.scheduler.current_time_ms,
        )