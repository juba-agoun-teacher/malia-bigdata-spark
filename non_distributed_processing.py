import pandas as pd
import time

def calculate_ratings_pandas(file_path='ratings.csv'):
    """
    Calcul des statistiques de ratings avec Pandas (non-distribué)
    """
    start_time = time.time()
    
    # Lecture des données
    df = pd.read_csv(file_path)
    print(f"Données chargées : {len(df)} lignes")
    
    end_data_loading_time = time.time()
    
    # Calculs des métriques (################   A completer !  #######)

    # 1. Rating moyen par item
    avg_rating_per_item = df.groupby.....
    
    # 2. Nombre de ratings par item
    count_per_item = ....
    
    # 3. Rating moyen par utilisateur
    avg_rating_per_user = ...
    
    # 4. Les 10 Items les plus populaires
    top_items = count_per_item.sort_values(ascending=False).head(10)
    
    # 5. Les 10 utilisateurs les plus actifs
    user_activity = df.groupby....
    
    end_time_processing = time.time()

    data_loading_time = end_data_loading_time - start_time
    execution_time = end_time_processing - start_time
    
    print(f"\n=== Résultats Pandas (Non-Distribué) ===")
    print(f"Temps d'exécution : {execution_time:.2f} secondes")
    print(f"Nombre d'items : {len(avg_rating_per_item)}")
    print(f"Nombre d'utilisateurs : {len(avg_rating_per_user)}")
    print(f"\nTop 5 items populaires :")
    print(top_items.head())
    
    return execution_time, data_loading_time

# Exécuter
pandas_time = calculate_ratings_pandas()