#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Genera un corpus grande y reproducible a partir de input/*.txt.

Uso:
    python generar_datos.py [MB_TOTALES] [MB_POR_ARCHIVO] [DIRECTORIO]

Ejemplo (1 GB dividido en bloques de 128 MB):
    python generar_datos.py 1024 128 datos
"""

import os
import sys


def main():
    total_mb = int(sys.argv[1]) if len(sys.argv) > 1 else 1024
    parte_mb = int(sys.argv[2]) if len(sys.argv) > 2 else 128
    salida = sys.argv[3] if len(sys.argv) > 3 else "datos"

    lineas = []
    for ruta in ("input/texto1.txt", "input/texto2.txt"):
        with open(ruta, "rb") as archivo:
            lineas.extend(linea.strip() for linea in archivo if linea.strip())

    bloque = b"\n".join(lineas) + b"\n"
    trozo = bloque * max(1, (1024 * 1024) // len(bloque))

    objetivo = total_mb * 1024 * 1024
    objetivo_parte = parte_mb * 1024 * 1024

    if not os.path.isdir(salida):
        os.makedirs(salida)

    total = 0
    numero = 0
    while total < objetivo:
        nombre = os.path.join(salida, "parte_%02d" % numero)
        escritos_parte = 0
        with open(nombre, "wb") as archivo:
            while escritos_parte < objetivo_parte and total < objetivo:
                permitido = min(objetivo_parte - escritos_parte, objetivo - total)
                veces = (permitido + len(trozo) - 1) // len(trozo)
                dato = (trozo * veces)[:permitido]
                archivo.write(dato)
                escritos_parte += len(dato)
                total += len(dato)
        print("%s: %d bytes" % (nombre, escritos_parte))
        numero += 1

    print("TOTAL: %d bytes en %d archivos" % (total, numero))
    print("Bloques de 6 lineas: %d" % (total // len(bloque)))


if __name__ == "__main__":
    main()
