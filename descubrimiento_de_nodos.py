#!/usr/bin/env python3

import asyncio
import signal
import sys
from typing import List, Optional, Tuple
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import argparse
import logging
from pathlib import Path
from datetime import datetime
from tqdm import tqdm
import ipaddress


def setup_logging(
    log_file: Optional[str] = None, verbose: bool = False
) -> logging.Logger:
    if log_file:
        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)

    log_level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[],
    )

    logger = logging.getLogger("DescubrimientodeNodos")
    logger.setLevel(log_level)

    logger.handlers.clear()

    console_handler = logging.StreamHandler()
    console_handler.setLevel(log_level)
    console_formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
    console_handler.setFormatter(console_formatter)
    logger.addHandler(console_handler)

    if log_file:
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(log_level)
        file_formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)

    return logger


logger = setup_logging()


class Escanernodos:
    def __init__(self, red: str):
        self.red = red
        self.nodos_activos: List[str] = []
        self._ejecutando = True
        self._nodos_escaneados = 0
        self._total_nodos = 0

        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum: int, frame) -> None:
        logger.info("\n[!] Saliendo ... \n")
        self._ejecutando = False
        sys.exit(1)

    def ping_nodo(self, direccion_ip: str) -> Optional[str]:
        if not self._ejecutando:
            return None

        try:
            result = subprocess.run(
                ["ping", "-c", "1", direccion_ip],
                capture_output=True,
                text=True,
                timeout=2,
            )

            if result.returncode == 0:
                return direccion_ip

        except subprocess.TimeoutExpired:
            logger.debug(f"Timeout de ping para {direccion_ip}")
        except subprocess.CalledProcessError:
            logger.debug(f"Ping falló para {direccion_ip}")
        except Exception as e:
            logger.debug(f"Error inesperado haciendo ping a {direccion_ip}: {e}")

        return None

    def escanear_nodos_sync(self) -> List[str]:
        logger.info(
            f"Iniciando escaneo de descubrimiento de nodos en la red {self.red}"
        )
        start_time = time.time()

        try:
            network_obj = ipaddress.IPv4Network(self.red, strict=False)
            direcciones_ip = [str(ip) for ip in network_obj.hosts()]
        except ValueError as e:
            logger.error(f"Formato de red inválido: {e}")
            return []

        self._total_nodos = len(direcciones_ip)
        self._nodos_escaneados = 0
        nodos_activos = []

        pbar = tqdm(
            total=self._total_nodos,
            desc=f"Escaneando {self.red}",
            unit="nodos",
            ncols=80,
        )

        with ThreadPoolExecutor(max_workers=100) as executor:
            future_to_ip = {
                executor.submit(self.ping_nodo, ip): ip for ip in direcciones_ip
            }

            for future in as_completed(future_to_ip):
                if not self._ejecutando:
                    break

                ip = future_to_ip[future]
                self._nodos_escaneados += 1

                pbar.update(1)

                try:
                    result = future.result()
                    if result is not None:
                        nodos_activos.append(result)
                        print(f"\t[+] Nodo {result} - ACTIVO")
                        logger.info(f"Nodo activo encontrado: {result}")
                except Exception as e:
                    logger.error(f"Error procesando nodo {ip}: {e}")

        pbar.close()

        elapsed_time = time.time() - start_time
        logger.info(f"Escaneo completado en {elapsed_time:.2f} segundos")
        logger.info(f"Encontrados {len(nodos_activos)} nodos activos")

        return sorted(nodos_activos, key=lambda ip: ipaddress.IPv4Address(ip))

    async def ping_nodo_async(self, direccion_ip: str) -> Optional[str]:
        if not self._ejecutando:
            return None

        try:
            process = await asyncio.create_subprocess_exec(
                "ping",
                "-c",
                "1",
                direccion_ip,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )

            await asyncio.wait_for(process.communicate(), timeout=2)

            if process.returncode == 0:
                return direccion_ip

        except asyncio.TimeoutError:
            logger.debug(f"Timeout de ping para {direccion_ip}")
        except Exception as e:
            logger.debug(f"Error inesperado haciendo ping a {direccion_ip}: {e}")

        return None

    async def escanear_nodos_async(self) -> List[str]:
        logger.info(
            f"Iniciando escaneo asíncrono de descubrimiento de nodos en la red {self.red}"
        )
        start_time = time.time()

        try:
            network_obj = ipaddress.IPv4Network(self.red, strict=False)
            direcciones_ip = [str(ip) for ip in network_obj.hosts()]
        except ValueError as e:
            logger.error(f"Formato de red inválido: {e}")
            return []

        self._total_nodos = len(direcciones_ip)
        self._nodos_escaneados = 0

        tasks = [self.ping_nodo_async(ip) for ip in direcciones_ip]
        nodos_activos = []

        pbar = tqdm(
            total=self._total_nodos,
            desc=f"Escaneo asíncrono {self.red}",
            unit="nodos",
            ncols=80,
        )

        batch_size = 100
        for i in range(0, len(tasks), batch_size):
            if not self._ejecutando:
                break

            batch = tasks[i : i + batch_size]
            results = await asyncio.gather(*batch, return_exceptions=True)

            for j, result in enumerate(results):
                self._nodos_escaneados += 1

                pbar.update(1)

                if isinstance(result, Exception):
                    logger.debug(
                        f"Error en lote {i//batch_size}, nodo {direcciones_ip[i + j]}: {result}"
                    )
                elif result is not None:
                    nodos_activos.append(result)
                    print(f"\t[+] Nodo {result} - ACTIVO")
                    logger.info(f"Nodo activo encontrado: {result}")

        pbar.close()

        elapsed_time = time.time() - start_time
        logger.info(f"Escaneo asíncrono completado en {elapsed_time:.2f} segundos")
        logger.info(f"Encontrados {len(nodos_activos)} nodos activos")

        return sorted(nodos_activos, key=lambda ip: ipaddress.IPv4Address(ip))


def validar_red(red: str) -> bool:
    try:
        ipaddress.IPv4Network(red, strict=False)
        return True
    except ValueError:
        return False


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Herramienta de Descubrimiento de nodos - Escanea nodos activos en una red",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Ejemplos:
  python nodo_discovery.py 10.50.96.0/24
  python nodo_discovery.py 192.168.1.0/24 --async
  python nodo_discovery.py 172.16.0.0/16 --log-file logs/nodos.log --verbose
        """,
    )

    parser.add_argument(
        "red", help="Red objetivo en notación CIDR (ej., 10.50.96.0/24)"
    )

    parser.add_argument(
        "--async",
        action="store_true",
        dest="use_async",
        help="Usar escaneo asíncrono (más rápido para redes grandes)",
    )

    parser.add_argument(
        "--verbose", "-v", action="store_true", help="Habilitar logging detallado"
    )

    parser.add_argument(
        "--log-file",
        type=str,
        help="Ruta del archivo de log (predeterminado: logs/nodo_discovery_YYYYMMDD_HHMMSS.log)",
    )

    parser.add_argument(
        "--no-progress", action="store_true", help="Deshabilitar barra de progreso"
    )

    args = parser.parse_args()

    if args.log_file:
        log_file = args.log_file
    else:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_file = f"logs/nodo_discovery_{timestamp}.log"

    global logger
    logger = setup_logging(log_file, args.verbose)

    if not validar_red(args.red):
        logger.error(f"Formato de red inválido: {args.red}")
        logger.error("Por favor use notación CIDR (ej., 10.50.96.0/24)")
        sys.exit(1)

    try:
        logger.info(f"Iniciando Herramienta de Descubrimiento de nodos")
        logger.info(f"Red: {args.red}")
        logger.info(f"Modo: {'Asíncrono' if args.use_async else 'Síncrono'}")
        logger.info(f"Archivo de log: {log_file}")

        scanner = Escanernodos(red=args.red)

        if args.use_async:
            nodos_activos = asyncio.run(scanner.escanear_nodos_async())
        else:
            nodos_activos = scanner.escanear_nodos_sync()

        if nodos_activos:
            print(f"\n[*] Resumen del Escaneo:")
            print(f"[*] Red: {args.red}")
            print(f"[*] nodos activos encontrados: {len(nodos_activos)}")
            print(f"[*] nodos activos: {', '.join(nodos_activos)}")
            logger.info(
                f"Escaneo completado exitosamente. Encontrados {len(nodos_activos)} nodos activos."
            )
        else:
            print(f"\n[*] No se encontraron nodos activos en la red {args.red}")
            logger.info(
                "Escaneo completado exitosamente. No se encontraron nodos activos."
            )

    except KeyboardInterrupt:
        logger.info("\n[!] Escaneo interrumpido por el usuario")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Error inesperado: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
