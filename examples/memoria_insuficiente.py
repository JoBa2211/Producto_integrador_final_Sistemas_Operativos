from core.process import ProcessControlBlock, ProcessState
from core.resource import RAM_BYTES, ResourcePool
from core.scheduler import Scheduler
from core.shared_memory import SharedMemoryManager
from ui.cli import print_error


def run_oversized_memory_demo(
    memory: ResourcePool,
    scheduler: Scheduler,
    processes: list[ProcessControlBlock],
) -> None:
    """Demuestra el error de solicitar mas RAM que la capacidad total."""
    if scheduler.shared_memory_manager is None:
        scheduler.shared_memory_manager = SharedMemoryManager(memory)
    elif scheduler.shared_memory_manager.resources is not memory:
        raise ValueError("El planificador y el administrador usan otra RAM.")

    process = ProcessControlBlock(
        name="Demo-RAM-imposible",
        priority=2,
        cpu_burst_ms=5,
        memory_bytes=RAM_BYTES + 1,
    )
    processes.append(process)
    if scheduler.event_logger is not None:
        scheduler.event_logger.record(
            "PROCESS_CREATED",
            simulation_time_ms=scheduler.current_time_ms,
            process=process,
            details={
                "memory_bytes": process.memory_bytes,
                "source": "demonstration",
            },
        )

    scheduler.schedule_arrival(process, scheduler.current_time_ms)
    print("\nCaso demostrativo: solicitud superior a la RAM del sistema")
    print(
        f"El programa solicita {process.memory_bytes} bytes, pero la RAM "
        f"total solo tiene {RAM_BYTES} bytes."
    )
    for arriving_process in scheduler.admit_due_arrivals():
        admitted = scheduler.admit_arrived_process(arriving_process)
        if admitted is not None:
            raise RuntimeError(
                "La demostracion esperaba el rechazo de la solicitud imposible."
            )
        print_error(
            f"ERROR ESPECIFICO: PID {process.pid} ({process.name}) no puede "
            "ejecutarse porque su solicitud supera la capacidad total de RAM. "
            f"Causa: {process.termination_detail}"
        )

    if process.state is not ProcessState.TERMINATED:
        raise RuntimeError("La solicitud imposible no termino con error.")
    if process.pid in memory.memory_allocations:
        raise RuntimeError("La demostracion asigno RAM a una solicitud imposible.")

    print("No se asigno memoria ni se modificaron los bloques de RAM:")
    print(memory.list_memory_blocks())
