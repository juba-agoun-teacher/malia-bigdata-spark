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