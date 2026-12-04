#!/usr/bin/env python3
import sys
current_word, total = None, 0
for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")  #Découpage de la ligne
    if len(parts) != 2:  #Vérification
        continue
    word, count = parts  #Récupération du mot et du compteur
    try:
        count = int(count)    #Conversion en entier
    except ValueError:
        continue
    #! compter les mots
    if word == current_word:
        total += count
    else:
        if current_word is not None:
            print("%s\t%d" % (current_word, total))
        current_word, total = word, count #remplace l'ancien mot par le nouveau.
if current_word is not None:           #afficher le dernier mot
    print("%s\t%d" % (current_word, total))
