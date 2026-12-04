#!/usr/bin/env python3
import sys
current, total = None, 0.0
for line in sys.stdin:    #Lecture des données
    parts = line.rstrip("\n").split("\t")  #Découpage de la ligne
    if len(parts) != 2:    # vérifie qu'on a exactement deux éléments
        continue
    magasin = parts[0]   #Récupération du magasin
    try:
        cout = float(parts[1])
    except ValueError:
        continue
    #! calculer la somme
    if magasin == current:   #Comparaison des magasins
        total += cout
    else:
        if current is not None:
            print("%s\t%.2f" % (current, total))
        current, total = magasin, cout
if current is not None:
    print("%s\t%.2f" % (current, total))
