# Big Data - Traitement de données

## Objectif Global
   
- Comprendre les concepts fondamentaux de MapReduce
- Démontrer l'importance du multi-processing et de la distribution
- Comparer les performances entre approches centralisées et distribuées
- Maîtriser PySpark pour le traitement distribué de données

---

# Partie 1 : Big Data - Multi-coeurs (MapReduce)

## Objectif
   
- Comprendre les concepts fondamentaux de MapReduce
- Démontrer l'importance du multi-processing dans le traitement distribué des données
- Comprendre les enjeux et les avantages de la distribution

## Calcul de la fréquence des mots dans un grand ensemble de documents

Dans cet exercice, nous allons simuler le traitement d'un grand ensemble de documents textuels pour calculer la fréquence des mots à l'aide de la technique MapReduce, tout en exploitant le multi-processing pour accélérer le traitement.


## 1. Processus de MapReduce

Proposez la démarche à suivre pour effectuer la tâche de comptage des mots dans le cas d'un grand nombre de documents.

## Programmation 

### 1. Préparation des données :

Téléchargez ce document texte [__ici__](https://univlyon2fr-my.sharepoint.com/:t:/g/personal/juagoun_univ-lyon2_fr/EfJKxaJewl9Jl946nMq9iaoBVw2U2jxnds6N-oc9k45VgA?e=PNRdNk) que vous utiliserez pour cet exercice. ( /!\ Ne tentez pas de le visualiser sur le navigateur!)


### 2. Développement du programme : 

#### Mono processeur

- Écrivez un programme qui calcule le nombre d'occurrences de chaque mot dans le document.

- Mesurez le temps d'exécution du programme.

#### Multi-processeurs

1. Écrivez une fonction Map qui prend un segment de document et produit une liste de paires clé-valeur, où la clé est un mot et la valeur est 1 (pour chaque occurrence du mot).

1. Écrivez une fonction Reduce qui prend une clé et une liste de valeurs (1 pour chaque occurrence du mot) et renvoie la somme des valeurs, représentant la fréquence du mot.

1. Implémentez une fonction principale qui divise les données en segments, applique la fonction Map à chaque segment en parallèle à l'aide du multi-processing, puis applique la fonction Reduce pour agréger les résultats finaux.

1.  Mesurez le temps d'exécution du programme avec différents nombres de processeurs (2, 3 et 4 processeurs par exemple)


**Indications:**

1. Pour le multi-processing, utilisez la fonction `Pool` du module `multiprocessing` de Python.
1. Pour agréger les résultats de la phase Map, utilisez la fonction `reduce` du module `functools`


### 3. Questions supplémentaires :

1. Utilisez une bibliothèque de visualisation pour représenter graphiquement les résultats obtenus (ex. : matplotlib, plotly).

1. Comment le multi-processing affecte-t-il les performances de votre programme par rapport à une exécution séquentielle ? Analysez les résultats.

1. Quels sont les avantages et les limitations de l'utilisation de MapReduce pour ce type de traitement de données distribuées ?

---

# Partie 2 : Analyse des Ratings - Approche Pandas (Non-Distribuée)

## Objectif

- Générer un dataset réaliste de ratings
- Implémenter une solution avec Pandas servant de baseline
- Comprendre les limitations de l'approche centralisée
- Établir une référence de performance

## 1. Génération du Dataset

### Description

Nous créons un dataset réaliste représentant un système de recommandation avec ces paramètres par défaut:
- **Users** : 10 000 utilisateurs distincts
- **Items** : 5 000 articles/produits distincts
- **Ratings** : 1 000 000 évaluations (sur une échelle 1-5)
- **Timestamps** : Distribution temporelle sur une année

### Fichier: `generate_data.py`

```python
import random
import csv
from datetime import datetime, timedelta

def generate_ratings_dataset(num_users=10000, num_items=5000, num_ratings=1000000):
    """
    Génère un dataset de ratings pour simuler un système de recommandation
    """
    with open('ratings.csv', 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['user_id', 'item_id', 'rating', 'timestamp'])
        
        start_date = datetime(2023, 1, 1)
        for i in range(num_ratings):
            user_id = random.randint(1, num_users)
            item_id = random.randint(1, num_items)
            rating = random.randint(1, 5)
            timestamp = start_date + timedelta(days=random.randint(0, 365))
            
            writer.writerow([user_id, item_id, rating, timestamp.isoformat()])
    
    print(f"Dataset généré : {num_ratings} ratings")

# Générer le dataset
generate_ratings_dataset()

```

## 2. Implémentation Pandas

### Fichier: `non_distributed_processing.py`

Analyse complète du dataset avec Pandas calculant:
- Rating moyen par item
- Nombre de ratings par item
- Rating moyen par utilisateur
- Items les plus populaires
- Utilisateurs les plus actifs

**Livrables:**
- Mesure du temps d'exécution
- Affichage des statistiques descriptives (une seule fois suffit)
- Exporter les résultats des performances en temps moyen sur 5 exécutions en variant les différentes tailles du dataset (_c.-à-d._: 1M, 10M, 50M et 100M de lignes)


---

# Partie 3 : Traitement Distribué avec PySpark (Local)

## Objectif

- Implémenter la même analyse avec PySpark
- Exploiter le partitionnement configurable
- Comparer avec l'approche Pandas
- Comprendre les avantages de la distribution

## 1. Architecture Spark en Mode Local

### Configuration
- Spark en mode local avec configuration paramétrable
- Installation de Spark
- Partitionnement ajustable pour expérimentation
- Session Spark dédiée au traitement

### Métriques à Calculer
- Rating moyen par item
- Count et statistiques par item
- Rating moyen par utilisateur
- Top items et utilisateurs
- Distributions de ratings

## 2. Analyse avec spark: `spark_processing.py`
### Installons d'abord les dépendances nécessaires
Executez :

> sudo apt-get update && sudo apt-get install -y openjdk-11-jdk openjdk-11-jre

Ensuite, installons spark:
> pip install pyspark==3.5.0 2>&1 | tail -20

Pour pallier les erreurs d'usage de Spark version 3.5.0 nous allons forcer la VM à configurer Java 11 comme version par défaut:

> sudo update-alternatives --install /usr/bin/java java /usr/lib/jvm/java-11-openjdk-amd64/bin/java 1 && sudo update-alternatives --set java /usr/lib/jvm/java-11-openjdk-amd64/bin/java

N'oubliez pas de définir `JAVA_HOME`:
> export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 && java -version
> sudo rm /usr/bin/java && sudo ln -s /usr/lib/jvm/java-11-openjdk-amd64/bin/java /usr/bin/java && java -version

Pour vérifier la bonne version de Java: 
> /usr/lib/jvm/java-11-openjdk-amd64/bin/java -version

Créer un fichier `spark_processing.py`

```python
import os
import sys

# ============================================================
# CONFIGURATION JAVA 11 - OBLIGATOIRE POUR PYSPARK
# ============================================================

# # Forcer Java 11
# os.environ['JAVA_HOME'] = '/usr/lib/jvm/java-11-openjdk-amd64'
# os.environ['PATH'] = f"{os.environ['JAVA_HOME']}/bin:{os.environ.get('PATH', '')}"

# Configuration Hadoop (si besoin)
os.environ['HADOOP_HOME'] = '/tmp/hadoop'
os.environ['HADOOP_CONF_DIR'] = '/tmp/hadoop/conf'

# Créer les répertoires Hadoop nécessaires
os.makedirs('/tmp/hadoop/conf', exist_ok=True)

# ============================================================
# IMPORT PYSPARK
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, desc, stddev, min as spark_min, max as spark_max
import time

def create_spark_session(mode='local[*]', app_name='RatingsCalculation'):
    """Crée une session Spark avec configuration corrigée"""
    
    # Configuration complète pour éviter les erreurs Hadoop
    spark = SparkSession.builder \
        .appName(app_name) \
        .master(mode) \
        .config("spark.driver.memory", "1g") \
        .config("spark.executor.memory", "1g") \
        .config("spark.sql.warehouse.dir", "file:///tmp/spark-warehouse") \
        .config("spark.driver.host", "localhost") \
        .config("spark.hadoop.fs.defaultFS", "file:///") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
        .config("spark.sql.catalogImplementation", "in-memory") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()
    
    # Réduire les logs
    spark.sparkContext.setLogLevel("ERROR")
    
    return spark
def load_and_repartition_data(file_path, num_partitions):
    """
    Charge les données depuis un fichier CSV et les repartitionne
    
    Retourne: (spark_session, dataframe)
    """
    # Créer la session Spark
    spark = create_spark_session()
    
    # Lecture des données
    df = spark.read.csv(file_path, header=True, inferSchema=True)
    df = df.repartition(num_partitions)
    
    return spark, df

def analyze_ratings(df):
    """
    Effectue l'analyse statistique sur le dataframe de ratings
    
    Retourne: dict avec les résultats d'analyse
    """
    # 1. Rating moyen par item
    avg_rating_per_item = df.groupBy('item_id').agg(
        avg('rating').alias('avg_rating')
    )
    
    # 2. Nombre de ratings par item
    count_per_item = df.groupBy('item_id').agg(
        count('rating').alias('count')
    )
    
    # 3. Rating moyen par utilisateur
    avg_rating_per_user = df.groupBy('user_id').agg(
        avg('rating').alias('avg_rating')
    )
    
    # 4. Top items
    top_items = count_per_item.orderBy(desc('count')).limit(10)
    
    # Forcer l'exécution
    num_items = avg_rating_per_item.count()
    num_users = avg_rating_per_user.count()
    top_items_result = top_items.collect()
    
    return {
        'num_items': num_items,
        'num_users': num_users,
        'top_items': top_items_result,
        'avg_rating_per_item': avg_rating_per_item,
        'count_per_item': count_per_item,
        'avg_rating_per_user': avg_rating_per_user
    }

def calculate_ratings_spark(file_path='ratings.csv', num_partitions=8, var_parm=5):
    """
    Calcul des statistiques de ratings avec PySpark (distribué)
    """
    
    
    try:
        # Charger et repartitionner les données
        start_time = time.time()
        spark, df = load_and_repartition_data(file_path, num_partitions)
        end_loading_time = time.time()
        
        sum = 0
        for i in range(var_parm):
            results = analyze_ratings(df)
            end_time = time.time()
            execution_time = end_time - start_time
            sum += execution_time        
        mean_execution_time = sum / var_parm 
        loading_time = end_loading_time - start_time
               
        spark.stop()
        return mean_execution_time,loading_time
        
    except Exception as e:
        print(f"\n✗ ERREUR : {str(e)}")
        import traceback
        traceback.print_exc()
        return None

# Exécuter
execution_time, loading_data_time = calculate_ratings_spark()
print(f"Temps moyen d'exécution sur 5 runs : {execution_time:.2f} secondes")

```

**Questions:**

- Décrire les différents arguments de la fonction `SparkSession.builder`
- Décrire la fonction `df.repartition(num_partitions)`

---

# Partie 4 : Benchmark Automatisé et Visualisation

## Objectif

- Comparer les performances avec différents nombres de partitions
- Comparer les performances avec différentes tailles du dataset d'entrée
- Analyser l'impact du partitionnement
- Visualiser graphiquement les résultats


## 1. Benchmark Comparatif

### Variables Testées
- Pandas (référence)
- PySpark avec: 2, 4, 8, 16 partitions
- Datasets de : 1M, 10M, 50M et 100M de lignes

### Métriques Collectées
- Temps d'exécution
- Temps de chargement des données
- Nombre de lignes traitées
- Taux de speedup par rapport à Pandas


## Attentes
- ✅ Résultats et interprétations
- ✅ Graphiques de comparaison 