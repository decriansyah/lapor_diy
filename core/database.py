# core/database.py
import psycopg2
from config.settings import DB_CONFIG

class Database:
    def get_connection(self):
        return psycopg2.connect(**DB_CONFIG)

    def init_tables(self):
        queries = [
            """CREATE TABLE IF NOT EXISTS lapor_diy.lapor_main_data (
                crawling_time TIMESTAMP, complaint_id varchar(100) PRIMARY KEY, created_time TIMESTAMP, media varchar(50), complaint_title TEXT, complaint_detail TEXT, response_time varchar(30), 
                complaint_status varchar(50), agency_name TEXT, user_id varchar(100), username varchar(255), complaint_category TEXT, category_id varchar(40), row_index varchar(20), type varchar(100), complain_ticket varchar(255),
                response_time_label varchar(100)
            );""",

            """CREATE TABLE IF NOT EXISTS lapor_diy.lapor_response (
                complaint_id varchar(100), response_id varchar(50), response_created_time TIMESTAMP, response TEXT, responder_username_id varchar(50), responder_username varchar(255), 
                status_response varchar(50), response_type varchar(10), incident varchar(30), complain_ticket varchar(255), response_status varchar(20), 
                PRIMARY KEY (complaint_id, response_id)
            );""",

            """CREATE TABLE IF NOT EXISTS lapor_diy.lapor_disposition (
                disposition_id varchar(50) PRIMARY KEY, complaint_id varchar(100), unit_id varchar(30), user_id varchar(100), disposition_detail TEXT, 
                created_time TIMESTAMP, updated_time TIMESTAMP, deleted_time TIMESTAMP, agency_name varchar(255), agency_unit TEXT, complain_ticket varchar(255)
            );"""

        ]
        conn = self.get_connection()
        try:
            with conn.cursor() as cur:
                for q in queries: cur.execute(q)
            conn.commit()
            print("[SUCCESS] Database tables initialized.")
        finally: conn.close()

    def upsert(self, query, data):
        conn = self.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(query, data)
            conn.commit()
        except Exception as e:
            conn.rollback()
            print(f"[DB ERROR] {e}")
        finally: conn.close()