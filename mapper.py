# -*- coding: utf-8 -*-
from __future__ import print_function

import sys


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        # Normalización simple: minúsculas y separación por espacios.
        for token in line.lower().split():
            # Limpia puntuación básica alrededor de la palabra.
            word = token.strip(".,;:!?\"'()[]{}-_/\\")
            if word:
                print("{0}\t1".format(word))


if __name__ == "__main__":
    main()
