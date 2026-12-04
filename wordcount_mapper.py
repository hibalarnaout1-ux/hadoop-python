#!/usr/bin/env python3
import sys
for line in sys.stdin: #Lire les lignes
    for word in line.split():  #Découper les lignes en mots
        print("%s\t1" % word)
