from core.process import ProcessControlBlock, ProcessState
from core.resource import ResourcePool
from core.scheduler import Scheduler, SchedulingAlgorithm
from ui.cli import print_error


def run_message_demo(
    memory: ResourcePool,
    scheduler: Scheduler,
    processes: list[ProcessControlBlock],
) -> None:
    """Demuestra un envio programado y la entrega al siguiente turno receptor."""
    sender = ProcessControlBlock(
        name="Emisor-demo",
        priority=2,
        cpu_burst_ms=8,
        memory_bytes=16 * 1024 * 1024,
    )
    recipient = ProcessControlBlock(
        name="Destinatario-demo",
        priority=2,
        cpu_burst_ms=8,
        memory_bytes=16 * 1024 * 1024,
    )
    sender.configure_scheduled_message(
        recipient.pid,
        "El resultado de la tarea es 42.",
        after_cpu_ms=6,
    )

    for process in (sender, recipient):
        memory.request_memory(process)
        scheduler.enqueue(process)
        processes.append(process)
        if scheduler.event_logger is not None:
            scheduler.event_logger.record(
                "PROCESS_CREATED",
                simulation_time_ms=scheduler.current_time_ms,
                process=process,
                details={
                    "memory_bytes": process.memory_bytes,
                    "source": "message_demonstration",
                    "message_recipient_pid": process.message_recipient_pid,
                    "message_after_cpu_ms": process.message_after_cpu_ms,
                },
            )

    print("\nDemostracion de comunicacion mediante mensajes")
    print(
        f"PID {sender.pid} enviara un mensaje a PID {recipient.pid} "
        "al acumular 6 ms de CPU."
    )
    print(
        "El mensaje se guarda en el buzon FIFO del simulador, separado de "
        "los bloques de RAM simulada, y se muestra al iniciar el siguiente "
        "turno de su destinatario."
    )
    print("\nEstado inicial de la RAM:")
    _print_memory_state(memory, scheduler, processes)

    while scheduler.has_work:
        execution = scheduler.run_next()
        if execution is None:
            raise RuntimeError(
                "La demostracion no pudo continuar con procesos listos."
            )
        for message in execution.received_messages:
            print(
                f"PID {execution.process.pid} recibio de PID "
                f"{message.sender_pid}: {message.content}"
            )
        if execution.sent_message is not None:
            print(
                f"PID {execution.process.pid} envio el mensaje a PID "
                f"{execution.sent_message.recipient_pid} despues de "
                f"{execution.sent_message.sender_cpu_ms} ms de CPU."
            )
        if execution.message_rejection is not None:
            print_error(
                f"El envio de demostracion fue rechazado: "
                f"{execution.message_rejection}"
            )
            raise RuntimeError(
                f"El envio de demostracion fue rechazado: "
                f"{execution.message_rejection}"
            )
        print(
            f"PID {execution.process.pid} ejecuto "
            f"{execution.executed_ms} ms; restante: "
            f"{execution.process.remaining_cpu_ms} ms."
        )
        print("\nRAM durante el turno:")
        _print_memory_state(
            memory,
            scheduler,
            processes,
            cpu_pid=execution.process.pid,
            cpu_used_ms=execution.executed_ms,
        )
        if execution.completed:
            memory.release_memory(execution.process)
            print("RAM despues de liberar el bloque:")
            _print_memory_state(memory, scheduler, processes)

    if scheduler.message_channel.receive_all(
        recipient,
        scheduler.current_time_ms,
    ):
        raise RuntimeError(
            "El destinatario termino sin recibir el mensaje de demostracion."
        )
    print("\nEstado final de la RAM:")
    _print_memory_state(memory, scheduler, processes)
    print("La demostracion de mensajeria finalizo.")


def _print_memory_state(
    memory: ResourcePool,
    scheduler: Scheduler,
    processes: list[ProcessControlBlock],
    cpu_pid: int | None = None,
    cpu_used_ms: int | None = None,
) -> None:
    """Imprime el mapa de RAM con informacion del turno activo."""
    remaining_cpu_ms = None
    if scheduler.algorithm in {
        SchedulingAlgorithm.ROUND_ROBIN,
        SchedulingAlgorithm.PRIORITY,
    }:
        remaining_cpu_ms = {
            process.pid: process.remaining_cpu_ms
            for process in processes
        }
    else:
        cpu_pid = None
        cpu_used_ms = None

    suspended_pids = {
        process.pid
        for process in processes
        if process.state is ProcessState.SUSPENDED
    }
    shared_process_status = {}
    for process in processes:
        if process.shared_region_id is None:
            continue
        if process.shared_region_active:
            status = f"USANDO COMPARTIDA {process.shared_region_id}"
        elif process.pid in scheduler.memory_waiting_processes:
            status = f"ESPERANDO RAM {process.shared_region_id}"
        elif process.state is ProcessState.WAITING:
            status = f"ESPERANDO COMPARTIDA {process.shared_region_id}"
        else:
            status = f"ASOCIADO A COMPARTIDA {process.shared_region_id}"
        shared_process_status[process.pid] = status

    print(
        memory.draw_memory(
            remaining_cpu_ms=remaining_cpu_ms,
            cpu_pid=cpu_pid,
            cpu_used_ms=cpu_used_ms,
            suspended_pids=suspended_pids,
            shared_process_status=shared_process_status,
        )
    )
