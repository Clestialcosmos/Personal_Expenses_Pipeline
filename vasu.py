import pandas as pd
import logging
import os
import mysql.connector
from datetime import datetime

#___________FILES________________#
filepath = "D:/study/ETL-Pipeline/vasu/personal_transactions.csv"
garbagefile = "garbage.csv"
processlog = "process.log"

os.makedirs("data", exist_ok=True)

logging.basicConfig(level=logging.INFO)

#_______________MYSQL - CONNECTION_____________#
conn = mysql.connector.connect(
    host="localhost",
    user="root",
    password="Tanishq07@"
)

cursor = conn.cursor()

cursor.execute("CREATE DATABASE IF NOT EXISTS personal_transaction")
conn.database = "personal_transaction"
cursor.execute("USE personal_transaction")

cursor.execute("""
CREATE TABLE IF NOT EXISTS expenses (
    id INT AUTO_INCREMENT PRIMARY KEY,
    date DATE,
    amount FLOAT,
    merchant VARCHAR(255),
    category VARCHAR(100),
    UNIQUE(date, amount, merchant)
)
""")

conn.commit()


#____________EXTRACTION_____________#
def extract(filepath):
    try:
        df = pd.read_csv(filepath)
        print("Extraction completed")
        print("Rows loaded:", df.shape)
        return df
    except Exception as e:
        print("Extraction error:", e)
        return None


#_____________TRANSFORM_____________#
def transform(df):
    print("Starting Transform...")

    df = df.rename(columns={
        'Date': 'date',
        'Description': 'merchant',
        'Amount': 'amount'
    })

    df["date"] = pd.to_datetime(df["date"], errors="coerce")

    df["amount"] = df["amount"].abs()

    df["merchant"] = df["merchant"].astype(str).str.strip().str.lower()

    category_map = {
        'zomato': 'Food',
        'swiggy': 'Food',
        'uber': 'Travel',
        'ola': 'Travel'
    }

    df['category'] = df['merchant'].map(category_map).fillna('Miscellaneous')

    df = df.drop_duplicates(subset=['date', 'amount', 'merchant'])

    print("Transform completed")
    print("Rows after transform:", df.shape)

    return df


#__________________VALIDATE______________#
def validate(df):
    print("Starting Validation...")

    valid_rows = []
    rejected_rows = []

    for _, row in df.iterrows():
        if pd.isnull(row['date']):
            row['reason'] = "Invalid date"
            rejected_rows.append(row)
        elif row['amount'] <= 0:
            row['reason'] = "Invalid amount"
            rejected_rows.append(row)
        else:
            valid_rows.append(row)

    valid_df = pd.DataFrame(valid_rows)
    rejected_df = pd.DataFrame(rejected_rows)

    print("Valid rows:", len(valid_df))
    print("Rejected rows:", len(rejected_df))

    if not rejected_df.empty:
        rejected_df.to_csv(
            garbagefile,
            mode='a',
            index=False,
            header=not os.path.exists(garbagefile)
        )
        print("Rejected data saved to garbage.csv")

    return valid_df


#____________LOAD________#
def load(df):
    print("Loading into MySQL...")

    inserted = 0

    for _, row in df.iterrows():
        try:

            date_val = None
            if pd.notnull(row['date']):
                date_val = row['date'].strftime('%Y-%m-%d')

            amount_val = None
            if pd.notnull(row['amount']):
                amount_val = float(row['amount'])

            merchant_val = None
            if pd.notnull(row['merchant']):
                merchant_val = str(row['merchant'])

            category_val = None
            if pd.notnull(row['category']):
                category_val = str(row['category'])

            cursor.execute("""
            INSERT IGNORE INTO expenses (date, amount, merchant, category)
            VALUES (%s, %s, %s, %s)
            """, (
                date_val,
                amount_val,
                merchant_val,
                category_val
            ))

            inserted += 1

        except Exception as e:
            print("Insert error:", e)

    conn.commit()

    print(f"Rows inserted: {inserted}")

    df.to_csv("result.csv", index=False)
    df.to_json("result.json", orient="records", date_format="iso")

    print("Output saved")
#_________RUN PIPELINE_________________#
def run_pipeline(filepath):
    print(" Pipeline Started...\n")

    df = extract(filepath)
    if df is None:
        return

    df = transform(df)
    df = validate(df)
    load(df)

    print("Pipeline Completed Successfully!")


#_________START_________#
if __name__ == "__main__":
    run_pipeline(filepath)