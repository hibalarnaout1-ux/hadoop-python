# TP1 Hadoop : WordCount et total des ventes par magasin (Python)

## 1. Titre et description

**TP1 - Traitement Batch avec Hadoop (HDFS et MapReduce), version Python.**

Ce projet fait tourner un cluster Hadoop de 3 nœuds (1 master + 2 esclaves) avec **Docker**, puis exécute deux jobs MapReduce écrits en **Python** avec **Hadoop Streaming** (au lieu de Java) :

| Job | Rôle | Scripts |
|---|---|---|
| WordCount | Compter les occurrences de chaque mot | `wordcount_mapper.py`, `wordcount_reducer.py` |
| Total des ventes par magasin | Additionner les ventes de chaque magasin dans `purchases.txt` | `magasin_mapper.py`, `magasin_reducer.py` |

Données : `purchases.txt` (environ 211 Mo, 4 138 476 lignes), 6 colonnes séparées par des **tabulations** :

```
date    temps   magasin       produit   cout     paiement
2012-12-31  17:59  Chula Vista  Music     380.67   Visa
```

Résultat obtenu : **103 magasins**, total général **1 034 457 953,26**.

### Structure du dossier

```
hadoop-python/
├── wordcount_mapper.py       Map du WordCount
├── wordcount_reducer.py      Reduce du WordCount
├── magasin_mapper.py         Map : emet (magasin, cout)
├── magasin_reducer.py        Reduce : somme des couts par magasin
├── run_local.py              Simule map -> tri -> reduce en local (Windows)
├── sample_purchases.txt      Petit fichier de test (5 lignes)
├── text.txt                  Petit fichier de test (4 lignes)
├── resultat_magasin.txt      Resultat du job "total par magasin"
├── resultat_wordcount.txt    Resultat du WordCount
└── readme.md
```

## 2. Prérequis

| Logiciel | Pourquoi |
|---|---|
| **Docker Desktop** (lancé, état « Engine running ») | Faire tourner le cluster Hadoop |
| **PowerShell** | Taper les commandes `docker` sur la machine hôte |
| **Python 3** sur le PC | Tests locaux avec `run_local.py` (optionnel) |
| **VS Code** | Écrire les scripts (optionnel) |

Déjà dans l'image Docker `liliasfaxi/spark-hadoop:hv-2.7.2` : Hadoop 2.7.2 et **Python 3.5.2**.

Le fichier `purchases.txt` :
https://s3-eu-west-1.amazonaws.com/insat.lilia.bigdata.bucket/data/purchases.txt
(il est aussi dans `/root` du conteneur master).

> **Python 3.5 : pas de f-strings.** Le conteneur ne comprend pas `print(f"...")`. Les scripts utilisent `print("%s\t%s" % (...))`.

> **Où taper chaque commande ?**
> - Prompt `PS C:\...` = **PowerShell** (machine hôte) : commandes `docker ...`, `Out-File`, `dir`.
> - Prompt `root@hadoop-master` = **conteneur (bash)** : commandes `hadoop ...`, `cat`, `grep`, `python3`.
>
> Dans PowerShell, `hadoop` n'existe pas : il faut écrire `docker exec hadoop-master hadoop ...`.

## 3. Installation (de zéro jusqu'au cluster prêt)

### Étape 1 - Télécharger l'image et créer les conteneurs (PowerShell)

```powershell
docker pull liliasfaxi/spark-hadoop:hv-2.7.2

docker network create --driver=bridge hadoop

docker run -itd --net=hadoop -p 50070:50070 -p 8088:8088 -p 7077:7077 -p 16010:16010 `
    --name hadoop-master --hostname hadoop-master liliasfaxi/spark-hadoop:hv-2.7.2

docker run -itd -p 8040:8042 --net=hadoop --name hadoop-slave1 `
    --hostname hadoop-slave1 liliasfaxi/spark-hadoop:hv-2.7.2

docker run -itd -p 8041:8042 --net=hadoop --name hadoop-slave2 `
    --hostname hadoop-slave2 liliasfaxi/spark-hadoop:hv-2.7.2
```

Vérifier que les 3 conteneurs sont `Up` :

```powershell
docker ps
```

### Étape 2 - Copier les scripts dans le master (PowerShell)

Depuis le dossier `hadoop-python` (ouvert dans le terminal de VS Code) :

```powershell
docker cp . hadoop-master:/root/hadoop-python
```

### Étape 3 - Entrer dans le master et démarrer Hadoop

```powershell
docker exec -it hadoop-master bash
```

Puis dans le conteneur (bash) :

```bash
./start-hadoop.sh
jps        # doit lister NameNode, SecondaryNameNode, ResourceManager
```

### Étape 4 - Charger purchases.txt dans HDFS (bash, dans le conteneur)

```bash
hadoop fs -mkdir -p input
hadoop fs -put -f /root/purchases.txt input
hadoop fs -ls input                    # purchases.txt, 211312924 octets
hadoop fs -tail input/purchases.txt    # dernieres lignes
```

Si `mkdir` répond `No such file or directory` : `hadoop fs -mkdir -p /user/root`.

Si `purchases.txt` n'est pas dans `/root`, le télécharger sur le PC puis le copier (PowerShell) :

```powershell
curl.exe -O https://s3-eu-west-1.amazonaws.com/insat.lilia.bigdata.bucket/data/purchases.txt
docker cp purchases.txt hadoop-master:/root/purchases.txt
```

### Étape 5 - Vérifier les scripts (bash, dans le conteneur)

```bash
cd /root/hadoop-python
ls
grep -n 'print(f' *.py      # ne doit rien afficher (pas de f-strings)
hadoop fs -cat input/purchases.txt | head -1000 | python3 wordcount_mapper.py | head -3
```

Le `BrokenPipeError` après `head` est normal.

## 4. Utilisation

### 4.1 Tester en local, sans Hadoop

**PowerShell** (depuis le dossier du projet) :

```powershell
python run_local.py wordcount_mapper.py wordcount_reducer.py text.txt
python run_local.py magasin_mapper.py magasin_reducer.py sample_purchases.txt
```

**bash** (dans le conteneur ou Git Bash) : le `sort` simule la phase shuffle & sort de Hadoop.

```bash
cat text.txt | python3 wordcount_mapper.py | sort | python3 wordcount_reducer.py
cat sample_purchases.txt | python3 magasin_mapper.py | sort | python3 magasin_reducer.py
```

Résultat attendu pour `sample_purchases.txt` :

```
Chula Vista     400.00
Hialeah         200.00
Reno            277.27
```

Créer `sample_purchases.txt` avec de vraies tabulations (PowerShell : `` `t ``) :

```powershell
@(
"2012-12-31`t17:59`tChula Vista`tMusic`t380.67`tVisa",
"2012-12-31`t17:59`tHialeah`tToys`t115.21`tMasterCard",
"2012-12-31`t17:59`tChula Vista`tDVDs`t19.33`tCash",
"2012-12-31`t17:59`tReno`tBaby`t277.27`tDiscover",
"2012-12-31`t17:59`tHialeah`tToys`t84.79`tAmex"
) | Set-Content -Encoding ascii sample_purchases.txt
```

Créer `text.txt` (bash, dans le conteneur) :

```bash
printf '2024-01-01\t10:00\tMagasinA\tProduit1\t100\tCash\n2024-01-01\t11:00\tMagasinB\tProduit2\t200\tCard\n2024-01-02\t12:00\tMagasinA\tProduit3\t150\tCash\n2024-01-02\t13:00\tMagasinB\tProduit4\t50\tCard\n' > text.txt
```

### 4.2 Lancer le WordCount sur le cluster (bash, dans le conteneur)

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

Les villes à deux mots sont coupées (`Las` et `Vegas`), car le WordCount découpe sur les espaces.

### 4.3 Lancer le total des ventes par magasin (bash, dans le conteneur)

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

Variante avec **combiner** (même résultat, moins de données transférées) : ajouter `-combiner "python3 magasin_reducer.py"` avant `-reducer`.

### 4.4 Valider le résultat

Sur `text.txt` (bash, dans le conteneur) : le résultat doit être `MagasinA 250.00` et `MagasinB 250.00` (100 + 150 et 200 + 50).

```bash
hadoop fs -put -f text.txt input/text.txt
hadoop fs -rm -r -f output_text_magasin
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-2.7.2.jar \
  -files magasin_mapper.py,magasin_reducer.py \
  -mapper "python3 magasin_mapper.py" -reducer "python3 magasin_reducer.py" \
  -input input/text.txt -output output_text_magasin
hadoop fs -cat output_text_magasin/part-00000
```

Nombre de magasins et total général (PowerShell, sur le fichier récupéré) :

```powershell
(Get-Content resultat_magasin.txt | Measure-Object -Line).Lines
Get-Content resultat_magasin.txt | ForEach-Object { ($_ -split "`t")[1] } `
    | Measure-Object -Sum
```

Attendu : `103` et `1034457953,26`.

### 4.5 Récupérer les résultats sur Windows (PowerShell)

```powershell
docker exec hadoop-master hadoop fs -cat output_magasin/part-00000 `
    | Out-File -Encoding utf8 resultat_magasin.txt
docker exec hadoop-master hadoop fs -cat output_wc/part-00000 `
    | Out-File -Encoding utf8 resultat_wordcount.txt

dir resultat*
Get-Content resultat_magasin.txt -TotalCount 5
```

Ramener aussi les scripts corrigés du conteneur vers le Bureau :

```powershell
docker cp hadoop-master:/root/hadoop-python/. .
```

### 4.6 Suivre le cluster dans le navigateur

| Adresse | Contenu |
|---|---|
| http://localhost:50070 | NameNode (HDFS) : version, nœuds vivants (Live Nodes = 2), fichiers |
| http://localhost:8088 | YARN : liste des jobs (`FINISHED` / `SUCCEEDED`) |
| http://localhost:8040 | NodeManager de `hadoop-slave1` |
| http://localhost:8041 | NodeManager de `hadoop-slave2` |

### 4.7 Relancer après un redémarrage du PC

Lancer Docker Desktop (attendre « Engine running »), puis :

```powershell
docker ps -a
docker start hadoop-master hadoop-slave1 hadoop-slave2
docker exec -it hadoop-master bash
```

```bash
./start-hadoop.sh
hadoop fs -ls          # input, output_magasin, output_wc... doivent etre la
```

Les données HDFS sont conservées tant que les conteneurs ne sont pas supprimés.

## 5. Code des scripts

### wordcount_mapper.py

```python
#!/usr/bin/env python3
import sys

for line in sys.stdin:
    for word in line.split():          # equivalent de StringTokenizer
        print("%s\t1" % word)
```

### wordcount_reducer.py

```python
#!/usr/bin/env python3
import sys

current_word, total = None, 0

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) != 2:
        continue
    word, count = parts
    try:
        count = int(count)
    except ValueError:
        continue
    if word == current_word:
        total += count
    else:
        if current_word is not None:
            print("%s\t%d" % (current_word, total))
        current_word, total = word, count

if current_word is not None:
    print("%s\t%d" % (current_word, total))
```

### magasin_mapper.py

```python
#!/usr/bin/env python3
import sys

for line in sys.stdin:
    fields = line.rstrip("\n").split("\t")
    if len(fields) != 6:               # ignorer les lignes mal formees
        continue
    magasin, cout = fields[2], fields[4]
    try:
        float(cout)
    except ValueError:
        continue
    print("%s\t%s" % (magasin, cout))
```

### magasin_reducer.py

```python
#!/usr/bin/env python3
import sys

current, total = None, 0.0

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) != 2:
        continue
    magasin = parts[0]
    try:
        cout = float(parts[1])
    except ValueError:
        continue
    if magasin == current:
        total += cout
    else:
        if current is not None:
            print("%s\t%.2f" % (current, total))
        current, total = magasin, cout

if current is not None:
    print("%s\t%.2f" % (current, total))
```

### run_local.py

```python
#!/usr/bin/env python3
import subprocess, sys

mapper, reducer, fichier = sys.argv[1], sys.argv[2], sys.argv[3]

with open(fichier, "rb") as f:
    mapped = subprocess.run([sys.executable, mapper], stdin=f,
                            stdout=subprocess.PIPE, check=True).stdout

lines = sorted(mapped.decode("utf-8").splitlines(True))   # shuffle & sort
reduced = subprocess.run([sys.executable, reducer],
                         input="".join(lines).encode("utf-8"),
                         stdout=subprocess.PIPE, check=True).stdout
sys.stdout.write(reduced.decode("utf-8"))
```

## 6. Résultats obtenus

| Mesure | Valeur |
|---|---|
| Lignes de `purchases.txt` (Map input records) | 4 138 476 |
| Magasins (Reduce input groups) | 103 |
| Total général des ventes | 1 034 457 953,26 |
| Panier moyen | environ 249,96 |
| Durée du job | environ 40 secondes |
| Test `text.txt` | `MagasinA 250.00`, `MagasinB 250.00` |

Deux exécutions du job ont donné exactement le même résultat (vérifié avec `diff`).

## 7. Problèmes fréquents

| Symptôme | Cause | Solution |
|---|---|---|
| `subprocess failed with code 1` (tous les maps échouent) | f-strings avec Python 3.5 | Utiliser `%` ; vérifier avec `grep -n 'print(f' *.py` dans le conteneur |
| `docker: command not found` | Commande tapée dans le conteneur | La taper dans PowerShell |
| `hadoop` non reconnu dans PowerShell | Hadoop n'est que dans le conteneur | `docker exec hadoop-master hadoop ...` |
| `Out-File: command not found` | Commande PowerShell tapée dans le conteneur | `exit`, puis la taper dans PowerShell |
| `failed to connect to the docker API` | Docker Desktop n'est pas lancé | Le lancer, puis `docker start` des 3 conteneurs |
| `File exists` au `put` | Fichier déjà dans HDFS | Rien à faire, ou `-put -f` |
| `Output directory ... already exists` | Hadoop n'écrase pas la sortie | `hadoop fs -rm -r -f output_xxx` |
| Résultat vide pour le magasin | Colonnes séparées par des espaces | Utiliser des tabulations (`cat -A fichier` affiche `^I`) |
| `resultat_magasin.txt` vide | Le `docker exec` a échoué (Docker arrêté) | Relancer Docker, puis refaire la commande de l'étape 4.5 |

## 8. Homework AWS EMR

Le sujet demande d'exécuter un job sur AWS EMR avec RosettaHub. **Non réalisé** : la connexion Google à RosettaHub renvoie une erreur 404. Les mêmes scripts s'utiliseraient avec une étape EMR « Streaming program » (mapper et reducer en `s3://...`).