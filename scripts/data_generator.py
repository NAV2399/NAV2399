#!/usr/bin/env python3
"""
E-Commerce Data Generator
Generates realistic sample data for the e-commerce analytics platform.
"""

import json
import random
import uuid
from datetime import datetime, timedelta
from typing import Dict, List, Any
import pandas as pd
from faker import Faker
import numpy as np

fake = Faker()
Faker.seed(42)  # For reproducible data
random.seed(42)
np.random.seed(42)

class ECommerceDataGenerator:
    """Generates realistic e-commerce data for testing and development."""
    
    def __init__(self):
        self.categories = [
            'Electronics', 'Clothing', 'Books', 'Home & Garden', 'Sports',
            'Beauty', 'Toys', 'Automotive', 'Health', 'Jewelry'
        ]
        
        self.subcategories = {
            'Electronics': ['Smartphones', 'Laptops', 'Headphones', 'Cameras', 'Tablets'],
            'Clothing': ['Shirts', 'Pants', 'Dresses', 'Shoes', 'Accessories'],
            'Books': ['Fiction', 'Non-Fiction', 'Educational', 'Children', 'Comics'],
            'Home & Garden': ['Furniture', 'Kitchen', 'Decor', 'Tools', 'Plants'],
            'Sports': ['Fitness', 'Outdoor', 'Team Sports', 'Water Sports', 'Winter Sports'],
            'Beauty': ['Skincare', 'Makeup', 'Hair Care', 'Fragrances', 'Tools'],
            'Toys': ['Action Figures', 'Board Games', 'Educational', 'Dolls', 'Building'],
            'Automotive': ['Parts', 'Accessories', 'Tools', 'Care', 'Electronics'],
            'Health': ['Vitamins', 'Fitness', 'Personal Care', 'Medical', 'Wellness'],
            'Jewelry': ['Rings', 'Necklaces', 'Earrings', 'Bracelets', 'Watches']
        }
        
        self.brands = [
            'TechCorp', 'StyleMax', 'BookWorm', 'HomeComfort', 'SportsPro',
            'GlamourBeauty', 'FunToys', 'AutoExpert', 'HealthPlus', 'LuxuryGems'
        ]
        
        self.event_types = [
            'page_view', 'product_view', 'add_to_cart', 'remove_from_cart',
            'begin_checkout', 'purchase', 'search', 'login', 'logout', 'register'
        ]
        
        self.payment_methods = ['credit_card', 'debit_card', 'paypal', 'apple_pay', 'google_pay']
        self.transaction_statuses = ['completed', 'pending', 'failed', 'refunded']
        
        # Generate base customers for consistency
        self.customers = self._generate_customers(1000)
        self.products = self._generate_products(500)
    
    def _generate_customers(self, count: int) -> List[Dict[str, Any]]:
        """Generate customer data."""
        customers = []
        for _ in range(count):
            customer = {
                'customer_id': str(uuid.uuid4()),
                'email': fake.unique.email(),
                'first_name': fake.first_name(),
                'last_name': fake.last_name(),
                'phone': fake.phone_number(),
                'date_of_birth': fake.date_of_birth(minimum_age=18, maximum_age=80),
                'gender': random.choice(['Male', 'Female', 'Other']),
                'address': {
                    'street': fake.street_address(),
                    'city': fake.city(),
                    'state': fake.state(),
                    'country': fake.country(),
                    'postal_code': fake.postcode()
                },
                'registration_date': fake.date_time_between(start_date='-2y', end_date='now'),
                'last_login': fake.date_time_between(start_date='-30d', end_date='now'),
                'customer_segment': random.choice(['Premium', 'Regular', 'Budget', 'New'])
            }
            customers.append(customer)
        return customers
    
    def _generate_products(self, count: int) -> List[Dict[str, Any]]:
        """Generate product data."""
        products = []
        for _ in range(count):
            category = random.choice(self.categories)
            subcategory = random.choice(self.subcategories[category])
            brand = random.choice(self.brands)
            
            # Generate realistic prices based on category
            base_price = self._get_base_price_by_category(category)
            cost = base_price * random.uniform(0.4, 0.7)
            price = base_price * random.uniform(0.8, 1.5)
            
            product = {
                'product_id': str(uuid.uuid4()),
                'name': f"{brand} {fake.catch_phrase()} {subcategory}",
                'description': fake.text(max_nb_chars=200),
                'category': category,
                'subcategory': subcategory,
                'brand': brand,
                'price': round(price, 2),
                'cost': round(cost, 2),
                'inventory_count': random.randint(0, 1000),
                'weight': round(random.uniform(0.1, 10.0), 2),
                'dimensions': {
                    'length': round(random.uniform(5, 50), 1),
                    'width': round(random.uniform(5, 50), 1),
                    'height': round(random.uniform(1, 30), 1)
                }
            }
            products.append(product)
        return products
    
    def _get_base_price_by_category(self, category: str) -> float:
        """Get base price range by category."""
        price_ranges = {
            'Electronics': 200,
            'Clothing': 50,
            'Books': 15,
            'Home & Garden': 75,
            'Sports': 60,
            'Beauty': 25,
            'Toys': 30,
            'Automotive': 100,
            'Health': 40,
            'Jewelry': 150
        }
        return price_ranges.get(category, 50)
    
    def generate_web_events(self, count: int, start_date: datetime = None) -> List[Dict[str, Any]]:
        """Generate web event data."""
        if start_date is None:
            start_date = datetime.now() - timedelta(days=30)
        
        events = []
        for _ in range(count):
            customer = random.choice(self.customers)
            event_type = random.choice(self.event_types)
            
            # Generate realistic user agent
            user_agents = [
                'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
                'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36',
                'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36'
            ]
            
            event = {
                'event_id': str(uuid.uuid4()),
                'user_id': customer['customer_id'],
                'session_id': str(uuid.uuid4()),
                'event_type': event_type,
                'page_url': f"https://ecommerce.com/{fake.uri_path()}",
                'referrer_url': fake.url() if random.random() > 0.3 else None,
                'user_agent': random.choice(user_agents),
                'ip_address': fake.ipv4(),
                'timestamp': fake.date_time_between(start_date=start_date, end_date='now'),
                'properties': self._generate_event_properties(event_type)
            }
            events.append(event)
        
        return events
    
    def _generate_event_properties(self, event_type: str) -> Dict[str, Any]:
        """Generate event-specific properties."""
        base_properties = {
            'device_type': random.choice(['desktop', 'mobile', 'tablet']),
            'browser': random.choice(['Chrome', 'Firefox', 'Safari', 'Edge']),
            'os': random.choice(['Windows', 'macOS', 'Linux', 'iOS', 'Android'])
        }
        
        if event_type == 'product_view':
            product = random.choice(self.products)
            base_properties.update({
                'product_id': product['product_id'],
                'product_name': product['name'],
                'category': product['category'],
                'price': product['price']
            })
        elif event_type == 'search':
            base_properties['search_term'] = fake.word()
        elif event_type == 'add_to_cart':
            product = random.choice(self.products)
            base_properties.update({
                'product_id': product['product_id'],
                'quantity': random.randint(1, 5),
                'price': product['price']
            })
        
        return base_properties
    
    def generate_transactions(self, count: int, start_date: datetime = None) -> List[Dict[str, Any]]:
        """Generate transaction data."""
        if start_date is None:
            start_date = datetime.now() - timedelta(days=30)
        
        transactions = []
        for _ in range(count):
            customer = random.choice(self.customers)
            product = random.choice(self.products)
            quantity = random.randint(1, 5)
            unit_price = product['price']
            discount = round(unit_price * random.uniform(0, 0.2), 2)
            subtotal = unit_price * quantity - discount
            tax = round(subtotal * 0.08, 2)  # 8% tax
            total = subtotal + tax
            
            transaction = {
                'transaction_id': str(uuid.uuid4()),
                'user_id': customer['customer_id'],
                'order_id': str(uuid.uuid4()),
                'product_id': product['product_id'],
                'quantity': quantity,
                'price': unit_price,
                'discount': discount,
                'tax': tax,
                'total_amount': round(total, 2),
                'payment_method': random.choice(self.payment_methods),
                'status': random.choice(self.transaction_statuses),
                'transaction_date': fake.date_time_between(start_date=start_date, end_date='now')
            }
            transactions.append(transaction)
        
        return transactions
    
    def save_to_csv(self, data: List[Dict[str, Any]], filename: str):
        """Save data to CSV file."""
        df = pd.DataFrame(data)
        df.to_csv(filename, index=False)
        print(f"Saved {len(data)} records to {filename}")
    
    def save_to_json(self, data: List[Dict[str, Any]], filename: str):
        """Save data to JSON file."""
        with open(filename, 'w') as f:
            json.dump(data, f, indent=2, default=str)
        print(f"Saved {len(data)} records to {filename}")

def main():
    """Generate sample data files."""
    generator = ECommerceDataGenerator()
    
    # Create data directory if it doesn't exist
    import os
    os.makedirs('/workspace/data', exist_ok=True)
    
    print("Generating e-commerce sample data...")
    
    # Generate and save customers
    generator.save_to_csv(generator.customers, '/workspace/data/customers.csv')
    generator.save_to_json(generator.customers, '/workspace/data/customers.json')
    
    # Generate and save products
    generator.save_to_csv(generator.products, '/workspace/data/products.csv')
    generator.save_to_json(generator.products, '/workspace/data/products.json')
    
    # Generate and save web events
    web_events = generator.generate_web_events(5000)
    generator.save_to_csv(web_events, '/workspace/data/web_events.csv')
    generator.save_to_json(web_events, '/workspace/data/web_events.json')
    
    # Generate and save transactions
    transactions = generator.generate_transactions(2000)
    generator.save_to_csv(transactions, '/workspace/data/transactions.csv')
    generator.save_to_json(transactions, '/workspace/data/transactions.json')
    
    print("Data generation completed!")
    print("\nGenerated files:")
    print("- customers.csv/json (1000 records)")
    print("- products.csv/json (500 records)")
    print("- web_events.csv/json (5000 records)")
    print("- transactions.csv/json (2000 records)")

if __name__ == "__main__":
    main()