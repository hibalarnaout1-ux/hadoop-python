# TP1 Hadoop : WordCount et total des ventes par magasin (Python)

## 1. Titre et description

**TP1 - Traitement Batch avec Hadoop (HDFS et MapReduce), version Python.**

Ce projet fait tourner un cluster Hadoop de 3 nœuds (1 master + 2 esclaves) avec Docker, et exécute deux jobs MapReduce écrits en **Python** avec **Hadoop Streaming** (au lieu de Java) :

| Job | Rôle | Scripts |
|---|---|---|
| **WordCount** | Compter les occurrences de chaque mot d'un fichier | `wordcount_mapper.py`, `wordcount_reducer.py` |
| **Total des ventes par magasin** | Additionner les ventes de chaque magasin à partir de `purchases.txt` | `magasin_mapper.py`, `magasin_reducer.py` |

Les données (`purchases.txt`, environ 211 Mo, 4 138 476 lignes) ont 6 colonnes séparées par des **tabulations** :
`date  temps  magasin  produit  cout  paiement`.

Résultat obtenu : **103 magasins**, total général **1 034 457 953,26**.

Structure du projet :

```
hadoop-python/
├── wordcount_mapper.py
├── wordcount_reducer.py
├── magasin_mapper.py
├── magasin_reducer.py
├── run_local.py            (optionnel : simule map -> tri -> reduce en local)
├── sample_purchases.txt    (optionnel : petit fichier de test)
└── README.md
```

## 2. Prérequis

| Logiciel | Pourquoi |
|---|---|
| **Docker Desktop** (lancé, état « Engine running ») | Faire tourner le cluster Hadoop |
| **PowerShell** (ou tout terminal) | Taper les commandes `docker` sur la machine hôte |
| **Python 3** sur le PC | Tester les scripts en local (optionnel) |
| **VS Code** (ou autre éditeur) | Écrire les scripts (optionnel) |

Déjà fournis dans l'image Docker `liliasfaxi/spark-hadoop:hv-2.7.2` : Hadoop 2.7.2 et **Python 3.5.2**.

Fichier de données : `purchases.txt`
(https://s3-eu-west-1.amazonaws.com/insat.lilia.bigdata.bucket/data/purchases.txt). Il se trouve aussi dans `/root` du conteneur master.

> **Important : Python 3.5.** Le conteneur ne comprend pas les f-strings (`print(f"...")`). Les scripts utilisent `print("%s\t%s" % (...))`.

> **Où taper les commandes ?** Prompt `PS C:\...` = machine hôte (commandes `docker ...`). Prompt `root@hadoop-master` = conteneur (commandes `hadoop ...`).

## 3. Installation

Dans **PowerShell** :

```powershell
# Télécharger l'image
docker pull liliasfaxi/spark-hadoop:hv-2.7.2

# Créer le réseau et les 3 conteneurs
docker network create --driver=bridge hadoop

docker run -itd --net=hadoop -p 50070:50070 -p 8088:8088 -p 7077:7077 -p 16010:16010 `
    --name hadoop-master --hostname hadoop-master liliasfaxi/spark-hadoop:hv-2.7.2

docker run -itd -p 8040:8042 --net=hadoop --name hadoop-slave1 `
    --hostname hadoop-slave1 liliasfaxi/spark-hadoop:hv-2.7.2

docker run -itd -p 8041:8042 --net=hadoop --name hadoop-slave2 `
    --hostname hadoop-slave2 liliasfaxi/spark-hadoop:hv-2.7.2

# Vérifier : les 3 conteneurs doivent être "Up"
docker ps
```

Copier les scripts dans le master (depuis le dossier du projet) :

```powershell
docker cp . hadoop-master:/root/hadoop-python
```

Entrer dans le master, démarrer Hadoop et charger les données :

```powershell
docker exec -it hadoop-master bash
```

```bash
./start-hadoop.sh
jps                                   # NameNode, ResourceManager, SecondaryNameNode

hadoop fs -mkdir -p input
hadoop fs -put -f /root/purchases.txt input
hadoop fs -ls input                   # purchases.txt, 211312924 octets

cd /root/hadoop-python
grep -n 'print(f' *.py                # ne doit rien afficher
```

Si `mkdir` répond `No such file or directory` : `hadoop fs -mkdir -p /user/root`.

## 4. Utilisation

### Tester en local (sans Hadoop)

```bash
# Linux / macOS / conteneur
cat sample_purchases.txt | python3 magasin_mapper.py | sort | python3 magasin_reducer.py
```

```powershell
# Windows
python run_local.py magasin_mapper.py magasin_reducer.py sample_purchases.txt
python run_local.py wordcount_mapper.py wordcount_reducer.py file.txt
```

Les fichiers de test doivent contenir de vraies **tabulations** (en PowerShell : `` `t ``).

### Lancer le WordCount sur le cluster (dans le conteneur)

```bash
cd /root/hadoop-python
hadoop fs -rm -r -f output_wc

hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-2.7.2.jar \
  -files wordcount_mapper.py,wordcount_reducer.py \
  -mapper "python3 wordcount_mapper.py" \
  -reducer "python3 wordcount_reducer.py" \
  -input input/purchases.txt \
  -output output_wc

hadoop fs -tail output_wc/part-00000
```

### Lancer le total des ventes par magasin (dans le conteneur)

```bash
hadoop fs -rm -r -f output_magasin

hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-2.7.2.jar \
  -files magasin_mapper.py,magasin_reducer.py \
  -mapper "python3 magasin_mapper.py" \
  -reducer "python3 magasin_reducer.py" \
  -input input/purchases.txt \
  -output output_magasin

hadoop fs -cat output_magasin/part-00000 | head -20
```

Résultat attendu (extrait) :

```
Albuquerque     10052311.42
Anaheim         10076416.36
Anchorage       9933500.40
Arlington       10072207.97
Atlanta         9997146.70
```

Variante avec combiner (même résultat, moins de données transférées) : ajouter `-combiner "python3 magasin_reducer.py"`.

### Récupérer les résultats sur Windows (PowerShell)

```powershell
docker exec hadoop-master hadoop fs -cat output_magasin/part-00000 `
    | Out-File -Encoding utf8 resultat_magasin.txt
docker exec hadoop-master hadoop fs -cat output_wc/part-00000 `
    | Out-File -Encoding utf8 resultat_wordcount.txt
```

### Suivre le cluster dans le navigateur

| Adresse | Contenu |
|---|---|
| http://localhost:50070 | NameNode (HDFS) : version, nœuds vivants, fichiers |
| http://localhost:8088 | YARN : liste des jobs (`FINISHED` / `SUCCEEDED`) |
| http://localhost:8040 | NodeManager de `hadoop-slave1` |
| http://localhost:8041 | NodeManager de `hadoop-slave2` |

### Relancer après un redémarrage du PC

Lancer Docker Desktop, puis :

```powershell
docker start hadoop-master hadoop-slave1 hadoop-slave2
docker exec -it hadoop-master bash
```

```bash
./start-hadoop.sh
```

Les données HDFS sont conservées tant que les conteneurs ne sont pas supprimés.

### Problèmes fréquents

| Symptôme | Solution |
|---|---|
| `subprocess failed with code 1` | f-strings dans un script (Python 3.5) : utiliser `%` ; vérifier avec `grep -n 'print(f' *.py` |
| `docker: command not found` | Commande tapée dans le conteneur : la taper dans PowerShell |
| `hadoop` non reconnu dans PowerShell | Passer par `docker exec hadoop-master hadoop ...` |
| `failed to connect to the docker API` | Docker Desktop n'est pas lancé |
| `Output directory ... already exists` | `hadoop fs -rm -r -f output_xxx` avant de relancer |
| Résultat vide pour le magasin | Colonnes séparées par des espaces au lieu de tabulations |