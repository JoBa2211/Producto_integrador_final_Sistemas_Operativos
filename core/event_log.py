from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from core.process import ProcessControlBlock


class EventLogger:
    """Guarda eventos del simulador en un archivo JSON Lines persistente."""

    def __init__(self, file_path: Path | None = None) -> None:
        self.file_path = (
            file_path
            if file_path is not None
            else Path(__file__).resolve().parents[1] / "logs" / "eventos.jsonl"
        )
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = Lock()
        self._sequence = self._read_last_sequence()
        self.simulation_time_ms = 0

    def set_simulation_time(self, time_ms: int) -> None:
        if time_ms < 0:
            raise ValueError("El tiempo simulado no puede ser negativo.")
        self.simulation_time_ms = time_ms

    def _read_last_sequence(self) -> int:
        if not self.file_path.exists():
            return 0

        last_sequence = 0
        with self.file_path.open("r", encoding="utf-8") as event_file:
            for line_number, line in enumerate(event_file, start=1):
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as error:
                    raise RuntimeError(
                        f"El log esta danado en la linea {line_number}."
                    ) from error
                if not isinstance(event, dict):
                    raise RuntimeError(
                        f"El evento de la linea {line_number} no es un objeto."
                    )
                sequence = event.get("secuencia")
                if type(sequence) is not int or sequence <= last_sequence:
                    raise RuntimeError(
                        f"Secuencia no valida en la linea {line_number} del log."
                    )
                last_sequence = sequence
        return last_sequence

    def record(
        self,
        event: str,
        *,
        simulation_time_ms: int | None = None,
        process: ProcessControlBlock | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Agrega un evento ordenado con hora real y tiempo simulado."""
        with self._lock:
            sequence = self._sequence + 1
            entry = {
                "secuencia": sequence,
                "fecha_hora": datetime.now().astimezone().isoformat(
                    timespec="milliseconds"
                ),
                "tiempo_simulado_ms": (
                    self.simulation_time_ms
                    if simulation_time_ms is None
                    else simulation_time_ms
                ),
                "evento": event,
                "pid": process.pid if process is not None else None,
                "proceso": process.name if process is not None else None,
                "detalles": details or {},
            }
            with self.file_path.open("a", encoding="utf-8", newline="\n") as event_file:
                event_file.write(
                    json.dumps(entry, ensure_ascii=False, sort_keys=True) + "\n"
                )
                event_file.flush()
            self._sequence = sequence

    def read_events(self, limit: int | None = None) -> list[dict[str, Any]]:
        """Lee eventos guardados, opcionalmente limitando los mas recientes."""
        if limit is not None and limit <= 0:
            raise ValueError("El limite debe ser mayor que cero.")
        if not self.file_path.exists():
            return []

        events = []
        with self.file_path.open("r", encoding="utf-8") as event_file:
            for line_number, line in enumerate(event_file, start=1):
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as error:
                    raise RuntimeError(
                        f"El log esta danado en la linea {line_number}."
                    ) from error
                if not isinstance(event, dict):
                    raise RuntimeError(
                        f"El evento de la linea {line_number} no es un objeto."
                    )
                events.append(event)
        return events[-limit:] if limit is not None else events
