import requests
import csv
import sqlalchemy
from sqlalchemy import create_engine, text
from sqlalchemy import Table, Column, Integer, String, MetaData

DB_URI = 'postgresql://postgres:12345@localhost:5432/etl_db'
API_URL = 'https://fakestoreapi.com/products'
CSV_FILE = 'stock_updates.csv'


def extract_data():
    api_data = None
    csv_data = []

    print("Extraindo dados da API...")
    try:
        response = requests.get(API_URL)
        response.raise_for_status()
        print(response.status_code)
        api_data = response.json()
        print(f"Extraidos{len(api_data)} produtos da API")
    except requests.exceptions.RequestException as e:
        print(f"Erro ao extrair da API: {e}")
        return None, None
    
    print("Extraindo dados do arquivo CSV...")
    try:
        with open(CSV_FILE, 'r', newline='') as file:
            reader = csv.DictReader(file)
            for row in reader:
                csv_data.append(row)
        print(f"Extraídos {len(csv_data)} registros do CSV.")
    except FileNotFoundError:
        print(F"Erro: Arquivo '{CSV_FILE}' não encontrado.")
        return None, None
    except Exception as e:
        print(f"Erro ao ler arquivo CSV:{e}")
        return None, None
    
    return api_data, csv_data


def transform_data(api_data, csv_data):
    if not api_data or not csv_data:
        print("Dados insuficientes para a transformação.")
        return []
    
    print("Iniciando a transformação de dados...")
    transformed_products = []

    csv_stock_map = {int(item['product_id']): int(item['stock']) for item in csv_data}
    
    for product in api_data:
        try:
            product_id = int(product['id'])
            name = product['title']
            price = float(product['price'])
            stock = csv_stock_map.get(product_id, 0)

            transformed_products.append({
                'product_id' : product_id,
                'name': name,
                'price': price,
                'stock' : stock
            })
        except (ValueError, KeyError) as e:
          print(f"Erro na transformação de um item: {e}. Item ignorado.")
    

    print(f"Transformação concluída. {len(transformed_products)} itens prontos para carregar.")
    return transformed_products

def load_data(products):
    """Carrega os dados transformados no banco de dados usando SQLAlchemy."""
    if not products:
        print("Nenhum dado para carregar.")
        return

    print("Conectando ao banco de dados...")
    try:
        engine = create_engine(DB_URI)
        metadata = MetaData()

        inventory = Table('inventory', metadata,
            Column('product_id', Integer, primary_key=True),
            Column('name', String(255)),
            Column('price', sqlalchemy.Float),
            Column('stock', Integer)
        )

        metadata.create_all(engine) 
        
        with engine.connect() as connection:
            with connection.begin(): 
                for product in products:
                    existing_product = connection.execute(
                        text("SELECT 1 FROM inventory WHERE product_id = :product_id"),
                        {"product_id": product['product_id']}
                    ).fetchone()
                    
                    if existing_product:
                        update_statement = inventory.update().where(
                            inventory.c.product_id == product['product_id']
                        ).values(
                            name=product['name'],
                            price=product['price'],
                            stock=product['stock']
                        )
                        connection.execute(update_statement)
                        print(f"Atualizado: {product['name']}")
                    else:
                        insert_statement = inventory.insert().values(product)
                        connection.execute(insert_statement)
                        print(f"Inserido: {product['name']}")
            

        print("Carregamento concluído com sucesso!")
    except Exception as e:
        print(f"Erro no carregamento para o banco de dados: {e}")

def main():
    print("--- Iniciando Pipeline ETL ---")
    
    
    api_data, csv_data = extract_data()
    
    
    if api_data and csv_data:
        
        transformed_products = transform_data(api_data, csv_data)
    else:
        
        transformed_products = []

    
    if transformed_products:
        load_data(transformed_products)
    
    print("--- Pipeline ETL Finalizado ---")

if __name__ == "__main__":
    main()

