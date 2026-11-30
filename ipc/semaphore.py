from threading import Semaphore as ThreadSemaphore


class BinarySemaphore:
    """Semaforo binario no bloqueante para exclusion mutua simulada."""

    def __init__(self) -> None:
        self._semaphore = ThreadSemaphore(1)

    def try_acquire(self) -> bool:
        """Toma el semaforo si esta libre, sin bloquear al llamador."""
        return self._semaphore.acquire(blocking=False)

    def release(self) -> None:
        """Libera el semaforo para permitir una nueva adquisicion."""
        self._semaphore.release()
