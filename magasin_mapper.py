#!/usr/bin/env python3
import sys
for line in sys.stdin:         #Lire les données
    fields = line.rstrip("\n").split("\t")  #Nettoyage et séparation
    if len(fields) != 6:         #Vérification du nombre de colonnes
        continue
    magasin, cout = fields[2], fields[4]  #Extraction des informations
    try:                          #Vérification du coût
        float(cout)
    except ValueError:
        continue
    print("%s\t%s" % (magasin, cout))      #afficher le résultat du Mapper
