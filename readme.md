# TP1 Hadoop : traitement Batch avec HDFS et MapReduce (Python)

## 1. Description du projet

### Objectif
Prendre en main le framework **Apache Hadoop** et le patron **MapReduce** : déployer un cluster Hadoop de 3 nœuds avec Docker, stocker des données dans **HDFS** et les traiter avec des jobs MapReduce écrits en **Python** (Hadoop Streaming).

### Problématique
Le fichier `purchases.txt` contient **4 138 476 achats** (211 Mo). Comment calculer le **total des ventes par magasin** sur un fichier de cette taille ? Un traitement séquentiel sur une seule machine ne passe pas à l'échelle. Avec MapReduce, le fichier est découpé en blocs répartis sur plusieurs nœuds : chaque nœud traite sa part (phase **Map**), puis les résultats sont regroupés par magasin et additionnés (phase **Reduce**).

Format des données (6 colonnes séparées par des **tabulations**) :

```
date        temps   magasin       produit   cout     paiement
2012-12-31  17:59   Chula Vista   Music     380.67   Visa
```

## 2. Travail réalisé

| # | Tâche | Résultat |
|---|---|---|
| 1 | Déploiement d'un cluster Hadoop 2.7.2 avec Docker (1 master + 2 esclaves) | 3 conteneurs `Up`, 2 DataNodes vivants |
| 2 | Chargement de `purchases.txt` dans HDFS | 211 312 924 octets, réplication 2 |
| 3 | **WordCount** en Python (`wordcount_mapper.py`, `wordcount_reducer.py`) | Testé en local puis sur le cluster |
| 4 | **Application : total des ventes par magasin** (`magasin_mapper.py`, `magasin_reducer.py`) | 103 magasins, total 1 034 457 953,26 |
| 5 | Script de test local `run_local.py` (simule map, tri, reduce) | Test des scripts sans Hadoop sous Windows |
| 6 | Validation des résultats | Petit fichier connu (250 / 250), deux exécutions identiques (`diff`) |
| 7 | Supervision du cluster | Interfaces web NameNode (50070) et YARN (8088) |
| 8 | Option : combiner | Même résultat avec moins de données transférées |

### Principe de l'application (total par magasin)

| Phase | Traitement |
|---|---|
| Map | Découper la ligne sur la tabulation, vérifier les 6 colonnes, émettre (colonne 3 = magasin, colonne 5 = coût) |
| Shuffle & sort | Hadoop regroupe et trie les couples par magasin |
| Reduce | Additionner les coûts de chaque magasin (2 décimales) |

### Structure du dépôt

```
hadoop-python/
├── wordcount_mapper.py       Map du WordCount
├── wordcount_reducer.py      Reduce du WordCount
├── magasin_mapper.py         Map : emet (magasin, cout)
├── magasin_reducer.py        Reduce : somme des couts par magasin
├── run_local.py              Simule map -> tri -> reduce en local
├── sample_purchases.txt      Petit fichier de test (5 lignes)
├── text.txt                  Petit fichier de test (4 lignes)
├── resultat_magasin.txt      Resultat : total par magasin
├── resultat_wordcount.txt    Resultat du WordCount
├── captures/                 Captures d'ecran
└── README.md
```

### Installation et exécution (résumé)

**Prérequis :** Docker Desktop (lancé), PowerShell, Python 3 sur le PC (pour les tests locaux), le fichier `purchases.txt`.

**PowerShell (machine hôte) : créer le cluster et copier les scripts**

```powershell
docker pull liliasfaxi/spark-hadoop:hv-2.7.2
docker network create --driver=bridge hadoop

docker run -itd --net=hadoop -p 50070:50070 -p 8088:8088 -p 7077:7077 -p 16010:16010 `
    --name hadoop-master --hostname hadoop-master liliasfaxi/spark-hadoop:hv-2.7.2
docker run -itd -p 8040:8042 --net=hadoop --name hadoop-slave1 `
    --hostname hadoop-slave1 liliasfaxi/spark-hadoop:hv-2.7.2
docker run -itd -p 8041:8042 --net=hadoop --name hadoop-slave2 `
    --hostname hadoop-slave2 liliasfaxi/spark-hadoop:hv-2.7.2

docker cp . hadoop-master:/root/hadoop-python
docker exec -it hadoop-master bash
```

**bash (dans le conteneur) : démarrer Hadoop et charger les données**

```bash
./start-hadoop.sh
jps
hadoop fs -mkdir -p input
hadoop fs -put -f /root/purchases.txt input
```

**bash (dans le conteneur) : lancer le job « total des ventes par magasin »**

```bash
cd /root/hadoop-python
hadoop fs -rm -r -f output_magasin

hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-2.7.2.jar \
  -files magasin_mapper.py,magasin_reducer.py \
  -mapper "python3 magasin_mapper.py" \
  -reducer "python3 magasin_reducer.py" \
  -input input/purchases.txt \
  -output output_magasin

hadoop fs -cat output_magasin/part-00000 | head -20
```

Le WordCount se lance de la même façon avec `wordcount_mapper.py`, `wordcount_reducer.py` et `-output output_wc`.

**Test local sans Hadoop (PowerShell) :**

```powershell
python run_local.py magasin_mapper.py magasin_reducer.py sample_purchases.txt
```

> **Où taper chaque commande ?** Prompt `PS C:\...` = PowerShell (commandes `docker ...`). Prompt `root@hadoop-master` = conteneur (commandes `hadoop ...`). Dans PowerShell, une commande Hadoop s'écrit `docker exec hadoop-master hadoop ...`.

## 3. Technologies et bibliothèques utilisées

| Technologie | Rôle |
|---|---|
| **Apache Hadoop 2.7.2** | HDFS (stockage distribué), YARN (gestion des ressources), MapReduce |
| **Hadoop Streaming** (`hadoop-streaming-2.7.2.jar`) | Écrire le mapper et le reducer en Python |
| **Docker / Docker Desktop** | Cluster de 3 conteneurs, image `liliasfaxi/spark-hadoop:hv-2.7.2` |
| **Python 3.5.2** (conteneur) et Python 3 (PC) | Scripts mapper et reducer |
| **PowerShell** et **bash** | Commandes sur la machine hôte et dans le conteneur |
| **VS Code** | Édition du code |
| **Git** | Dépôt du groupe |

**Bibliothèques Python :** uniquement la bibliothèque standard (`sys` pour lire `stdin` et écrire sur `stdout` ; `subprocess` dans `run_local.py`). Aucun paquet externe à installer.

## 4. Résultats obtenus

### Total des ventes par magasin (extrait de `resultat_magasin.txt`)

```
Albuquerque     10052311.42
Anaheim         10076416.36
Anchorage       9933500.40
Arlington       10072207.97
Atlanta         9997146.70
Aurora          9992970.92
Austin          10057158.90
Bakersfield     10031208.92
Baltimore       10096521.45
Baton Rouge     10131273.23
```

### Chiffres du job (compteurs Hadoop)

| Mesure | Valeur |
|---|---|
| Lignes lues (Map input records) | 4 138 476 |
| Magasins (Reduce input groups) | 103 |
| Total général des ventes | 1 034 457 953,26 |
| Panier moyen | environ 249,96 |
| Tâches Map / Reduce | 2 / 1 (2 splits traités sur les 2 esclaves) |
| Données transférées au reducer (shuffle) | 75 658 854 octets |
| Durée | environ 40 secondes |

### Validation
- **Petit fichier connu** (`text.txt`, 4 lignes) : `MagasinA 250.00` (100 + 150) et `MagasinB 250.00` (200 + 50).
- **Échantillon** (`sample_purchases.txt`) : `Chula Vista 400.00`, `Hialeah 200.00`, `Reno 277.27`.
- **Deux exécutions** du job sur `purchases.txt` : résultats identiques (`diff` sans différence).

### Exemple WordCount (extrait de `resultat_wordcount.txt`)
Chaque ville apparaît environ 40 000 fois et chaque moyen de paiement environ 828 000 fois (`MasterCard` 828 524, `Visa` 827 221). Les villes à deux mots sont coupées (`Las` et `Vegas` : 80 178 chacun), car le WordCount découpe sur les espaces.

### Captures d'écran

**Docker Desktop** : les 3 conteneurs du cluster (`hadoop-master`, `hadoop-slave1`, `hadoop-slave2`) sont en cours d'exécution (points verts), avec les ports publiés 8040:8042 (slave1), 8041:8042 (slave2) et ceux du master. Les conteneurs `worker1` et `worker2` (image `hadoop-2.7.2`) sont arrêtés et ne sont pas utilisés dans ce TP.

![Docker Desktop : les 3 conteneurs du cluster](captures/capture_docker.png)

**YARN (ResourceManager, http://localhost:8088)** : job `FINISHED` / `SUCCEEDED`, 2 nœuds actifs.

![YARN : job terminé](captures/capture_yarn.png)

**NameNode (HDFS, http://localhost:50070)** : version 2.7.2, 2 Live Nodes, 0 Dead Node, aucun bloc sous-répliqué.

![NameNode : vue d'ensemble](captures/capture_namenode_1.png)

![NameNode : santé et stockage](captures/capture_namenode_2.png)

## 5. Difficultés rencontrées et solutions apportées

| Difficulté | Cause | Solution |
|---|---|---|
| Les jobs échouent : `subprocess failed with code 1` | Python 3.5.2 dans le conteneur ne comprend pas les f-strings | Remplacer `print(f"...")` par `print("%s\t%s" % (...))` ; vérifier avec `grep -n 'print(f' *.py` |
| Anciens scripts encore présents dans le conteneur | `docker cp` n'avait pas remplacé les fichiers corrigés | Recoller les scripts dans le conteneur, puis les ramener avec `docker cp hadoop-master:/root/hadoop-python/. .` |
| `docker: command not found` | Commande `docker` tapée dans le conteneur | La taper dans PowerShell (machine hôte) |
| `hadoop` non reconnu dans PowerShell | Hadoop n'existe que dans le conteneur | `docker exec hadoop-master hadoop ...` |
| `failed to connect to the docker API` | Docker Desktop n'était pas lancé | Lancer Docker Desktop, puis `docker start` des 3 conteneurs et `./start-hadoop.sh` |
| `Output directory ... already exists` | Hadoop n'écrase pas un dossier de sortie | `hadoop fs -rm -r -f output_xxx` avant chaque relance |
| Noms de villes à deux mots (`Baton Rouge`) | Un découpage sur les espaces les couperait | Découper sur la **tabulation** dans le mapper |
| Lignes mal formées possibles dans les données | Colonnes manquantes ou coût non numérique | Le mapper ignore les lignes qui n'ont pas 6 colonnes ou dont le coût n'est pas un nombre |
| Test local sous Windows (pas de `sort` ni `cat` comme sous Linux) | PowerShell | Script `run_local.py` qui enchaîne map, tri et reduce |
| Connexion à RosettaHub impossible (HTTP 404 après la connexion Google) | Page de retour introuvable côté RosettaHub | Non résolu : le homework AWS EMR n'a pas pu être réalisé (voir ci-dessous) |

### Homework AWS EMR
Le sujet demande d'exécuter un job sur AWS EMR avec RosettaHub. **Non réalisé** à cause de l'erreur de connexion ci-dessus. Les mêmes scripts Python s'utiliseraient avec une étape EMR « Streaming program » (mapper et reducer en `s3://...`).

## 6. Conclusion

Ce TP a permis de déployer un **cluster Hadoop de 3 nœuds avec Docker**, de stocker un fichier de 211 Mo dans **HDFS** et de comprendre le fonctionnement du modèle **MapReduce** (Map, shuffle & sort, Reduce). Le **WordCount** et l'application **« total des ventes par magasin »** ont été écrits en Python avec Hadoop Streaming, testés en local, puis exécutés avec succès sur les 4 138 476 lignes de `purchases.txt` : **103 magasins** et un total général de **1 034 457 953,26**. Les résultats ont été validés sur un petit fichier dont la réponse est connue (250 / 250) et confirmés par deux exécutions identiques.

Les principales difficultés étaient liées à l'environnement plus qu'à l'algorithme : version de Python du conteneur (3.5, sans f-strings), distinction entre le terminal Windows et le conteneur, Docker Desktop arrêté, et accès à RosettaHub pour le homework.

**Limites :**
- Le sujet est prévu en Java ; la version Python avec Hadoop Streaming reproduit le même traitement sans projet Maven ni compilation.
- Le homework **AWS EMR** n'a pas été réalisé (erreur de connexion à RosettaHub).

**Perspectives :**
- Exécuter les mêmes scripts sur un vrai cluster AWS EMR avec une étape « Streaming program ».
- Utiliser un **combiner** pour réduire les données transférées lors du shuffle (75 Mo dans notre job).
- Essayer d'autres traitements sur `purchases.txt` : total par produit, par moyen de paiement ou par mois.