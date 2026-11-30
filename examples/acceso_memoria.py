from core.process import (
    ExitReason,
    ProcessControlBlock,
)
from core.resource import ResourcePool
from core.scheduler import Scheduler, SchedulingAlgorithm
from core.shared_memory import SharedMemoryManager
from ui.cli import print_error


def run_memory_access_demo(
    memory: ResourcePool | None = None,
    scheduler: Scheduler | None = None,
    processes: list[ProcessControlBlock] | None = None,
) -> None:
    """Compara un acceso valido con otro que cruza el limite asignado."""
    memory = memory or ResourcePool()
    scheduler = scheduler or Scheduler(
        SchedulingAlgorithm.ROUND_ROBIN,
        quantum_ms=4,
        event_logger=memory.event_logger,
    )
    if scheduler.shared_memory_manager is None:
        scheduler.shared_memory_manager = SharedMemoryManager(memory)
    elif scheduler.shared_memory_manager.resources is not memory:
        raise ValueError("El planificador y el administrador usan otra RAM.")

    valid_process = ProcessControlBlock(
        name="Acceso-valido",
        priority=2,
        cpu_burst_ms=4,
        memory_bytes=128,
    )
    invalid_process = ProcessControlBlock(
        name="Acceso-fuera-limite",
        priority=2,
        cpu_burst_ms=4,
        memory_bytes=100,
    )
    valid_process.configure_memory_access(0, 8)
    invalid_process.configure_memory_access(99, 2)

    if processes is None:
        processes = []
    processes.extend((valid_process, invalid_process))

    memory.request_memory(valid_process)
    memory.request_memory(invalid_process)
    scheduler.enqueue(valid_process)
    scheduler.enqueue(invalid_process)

    print("\nCaso demostrativo: acceso dentro y fuera de los limites")
    print(
        "El primer proceso solicita 8 bytes desde la posicion 0, dentro de "
        "sus 128 bytes asignados, "
        "y debe continuar normalmente."
    )
    print(
        "El segundo solicita 2 bytes desde la posicion 99 de sus 100 bytes "
        "asignados; el segundo byte queda fuera y debe terminar por error."
    )
    print(memory.list_memory_blocks())

    while scheduler.has_work:
        execution = scheduler.run_next()
        if execution is None:
            break

        process = execution.process
        if execution.memory_access_attempted:
            access_end = (
                execution.memory_access_address
                + process.memory_access_size_bytes
                - 1
            )
            print(
                f"\nPID {process.pid} ({process.name}) intento acceder desde "
                f"la posicion relativa {process.memory_access_offset_bytes} B "
                f"(direccion fisica {execution.memory_access_address} B), "
                f"rango {execution.memory_access_address}-{access_end} B."
            )
            if execution.memory_access_valid:
                print("Acceso permitido; el proceso continua su ejecucion.")
            else:
                print_error(
                    f"NOTIFICACION: acceso fuera de limites. "
                    f"Causa de terminacion: {process.exit_reason.value}."
                )
                print_error(f"Detalle: {process.termination_detail}")
        else:
            print(
                f"\nPID {process.pid} ({process.name}) ejecuto "
                f"{execution.executed_ms} ms adicionales."
            )

        if process.exit_reason is ExitReason.NORMAL:
            print(f"PID {process.pid} completo su ejecucion normalmente.")
        elif process.exit_reason is ExitReason.ERROR:
            print_error(
                f"PID {process.pid} eliminado por error de memoria; "
                "no consumio tiempo de CPU."
            )

        if execution.completed:
            memory.release_memory(process)
            print(memory.draw_memory())

    print("\nEstado final del caso demostrativo:")
    print(memory.draw_memory())
