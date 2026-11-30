import sys

from core.event_log import EventLogger
from core.scheduler import Scheduler
from core.simulator import Simulator
from examples.acceso_memoria import run_memory_access_demo
from examples.agregar_programas_demostrativos import add_demonstration_programs
from examples.memoria_compartida import run_shared_memory_demo
from examples.memoria_insuficiente import run_oversized_memory_demo
from examples.mensajeria import run_message_demo
from ui.cli import (
    choose_action,
    choose_scheduler,
    create_process_interactive,
    display_active_processes,
    display_arrival_admissions,
    display_event_log,
    display_pending_programs,
    display_turn_completion,
    display_turn_execution,
    manage_processes,
    print_memory_state,
    run_demonstrations,
)


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    print("Bienvenido al Simulador del sistema Operativo BOX OS")
    event_logger = EventLogger()
    algorithm, quantum_ms = choose_scheduler()
    simulator = Simulator(Scheduler(algorithm, quantum_ms, event_logger))
    event_logger = simulator.event_logger
    scheduler = simulator.scheduler
    memory = simulator.memory
    processes = simulator.processes

    print(f"\nAlgoritmo activo: {scheduler.algorithm.value}")
    display_arrival_admissions(simulator.admit_scheduled_arrivals())
    print_memory_state(memory, scheduler, processes)
    print()
    print(memory.list_memory_blocks())

    demos = {
        "1": run_shared_memory_demo,
        "2": run_memory_access_demo,
        "3": run_oversized_memory_demo,
        "4": run_message_demo,
    }

    while True:
        action = choose_action(
            scheduler.has_execution_work,
            scheduler.has_pending_programs,
        )
        if action == "exit":
            break

        if action == "add":
            create_process_interactive(simulator)
        elif action == "next":
            execute_one_turn(simulator)
        elif action == "all":
            print("\nEjecutando todos los procesos pendientes:")
            while scheduler.has_execution_work:
                execute_one_turn(simulator)
        elif action == "manage":
            manage_processes(simulator)
        elif action == "demos":
            run_demonstrations(simulator, demos)
        elif action == "add_demo_programs":
            add_demonstration_programs(memory, scheduler, processes)
        elif action == "list_active":
            active_count = display_active_processes(processes, memory, scheduler)
            scheduler.record_event(
                "ACTIVE_PROCESS_LIST_VIEWED",
                details={"active_process_count": active_count},
            )
        elif action == "list_pending":
            pending_count = display_pending_programs(scheduler)
            if pending_count:
                scheduler.record_event(
                    "PENDING_PROGRAM_LIST_VIEWED",
                    details={"pending_program_count": pending_count},
                )
        elif action == "show_memory_map":
            print(memory.list_memory_blocks())
        elif action == "show_event_log":
            scheduler.record_event("EVENT_LOG_VIEWED")
            display_event_log(event_logger)

    print("\nSimulador cerrado.")
    simulator.close()
    print_memory_state(memory, scheduler, processes)


def execute_one_turn(simulator: Simulator) -> None:
    """Ejecuta un turno en core y delega su presentacion a la interfaz."""
    turn = simulator.execute_turn()
    display_turn_execution(turn, simulator)
    completion = simulator.finish_execution_turn(turn)
    display_turn_completion(turn, completion, simulator)


if __name__ == "__main__":
    main()
