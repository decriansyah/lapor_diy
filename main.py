import json
import argparse
import threading
import sys
from kafka import KafkaConsumer
from core.database import Database
from core.transformer import AduanTransformer
from config.settings import KAFKA_CONFIG, DB_CONFIG

def worker_detail(db, transformer, item):
    try:
        clean_data = transformer.transform_aduan(item)
        query = f"""
            INSERT INTO lapor_diy.lapor_main_data (
            crawling_time, complaint_id, created_time, media, complaint_title, 
            complaint_detail, response_time, complaint_status, agency_name, 
            user_id, username, complaint_category, category_id, row_index, 
            type, complain_ticket, response_time_label
        ) VALUES (
            %(crawling_time)s, %(complaint_id)s, %(created_time)s, %(media)s, %(complaint_title)s, 
            %(complaint_detail)s, %(response_time)s, %(complaint_status)s, %(agency_name)s, 
            %(user_id)s, %(username)s, %(complaint_category)s, %(category_id)s, %(row_index)s, 
            %(type)s, %(complain_ticket)s, %(response_time_label)s
        )
        ON CONFLICT (complaint_id) DO UPDATE SET
            crawling_time = EXCLUDED.crawling_time,
            complaint_status = EXCLUDED.complaint_status,
            response_time = EXCLUDED.response_time,
            row_index = EXCLUDED.row_index,
            response_time_label = EXCLUDED.response_time_label;
        """
        db.upsert(query, clean_data)
        print(f"[THREAD-DETAIL] Success: {clean_data['complaint_id']}")
    except Exception as e:
        print(f"[THREAD-DETAIL ERROR] {e}")

def worker_response(db, transformer, item):
    try:
        list_responses = transformer.transform_response(item)
        for res_data in list_responses:
            query = f"""
                INSERT INTO lapor_diy.lapor_response (
                    complaint_id, response_id, response_created_time, response,
                    responder_username_id, responder_username, status_response,
                    response_type, incident
                ) VALUES (
                    %(complaint_id)s, %(response_id)s, %(response_created_time)s, %(response)s,
                    %(responder_username_id)s, %(responder_username)s, %(status_response)s,
                    %(response_type)s, %(incident)s
                ) ON CONFLICT (response_id) DO NOTHING;
            """
            db.upsert(query, res_data)
        if list_responses:
            print(f"[THREAD-RESPONSE] Success: {len(list_responses)} items for ID {item['data']['id_aduan']}")
    except Exception as e:
        print(f"[THREAD-RESPONSE ERROR] {e}")

def worker_disposition(db, transformer, item):
    try:
        list_disposisi = transformer.transform_disposition(item)
        for disp_data in list_disposisi:
            query = f"""
                INSERT INTO lapor_diy.lapor_disposition (
                    disposition_id, complaint_id, unit_id, user_id,
                    disposition_detail, created_time, updated_time,
                    deleted_time, agency_name
                ) VALUES (
                    %(disposition_id)s, %(complaint_id)s, %(unit_id)s, %(user_id)s,
                    %(disposition_detail)s, %(created_time)s, %(updated_time)s,
                    %(deleted_time)s, %(agency_name)s
                ) ON CONFLICT (disposition_id) DO NOTHING;
            """
            db.upsert(query, disp_data)
        if list_disposisi:
            print(f"[THREAD-DISPOSITION] Success: {len(list_disposisi)} items for ID {item['data']['id_aduan']}")
    except Exception as e:
        print(f"[THREAD-DISPOSITION ERROR] {e}")

# def worker_tps3r_pu_new(db, transformer, item):

def main():
    parser = argparse.ArgumentParser(description="ETL Lapor Jogja - Multi-threading & Multi-target")
    parser.add_argument('--detail', action='store_true', help='Jalankan proses lapor_main_data')
    parser.add_argument('--response', action='store_true', help='Jalankan proses lapor_response')
    parser.add_argument('--disposition', action='store_true', help='Jalankan proses lapor_disposition')
    parser.add_argument('--all', action='store_true', help='Jalankan semua proses sekaligus')
    
    args = parser.parse_args()

    if not any([args.detail, args.response, args.disposition, args.all]):
        parser.print_help()
        sys.exit(1)

    db = Database()
    transformer = AduanTransformer()
    db.init_tables()
    consumer = KafkaConsumer(
        KAFKA_CONFIG['topic'],
        bootstrap_servers=KAFKA_CONFIG['bootstrap_servers'],
        group_id=KAFKA_CONFIG['group_id'],
        auto_offset_reset=KAFKA_CONFIG['auto_offset_reset'],
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    print(f"[*] ETL Started. Mode: {'ALL' if args.all else 'Selective'}")
    print(f"[*] Listening to Kafka Topic: {KAFKA_CONFIG['topic']}")

    try:
        for message in consumer:
            item = message.value
            msg_type = item.get("type")
            threads = []

            if msg_type == "detail":
                if args.all or args.detail:
                    t1 = threading.Thread(target=worker_detail, args=(db, transformer, item, ))
                    threads.append(t1)
                
                if args.all or args.response:
                    t2 = threading.Thread(target=worker_response, args=(db, transformer, item, ))
                    threads.append(t2)

            elif msg_type == "Rekap Aduan Sederhana":
                if args.all or args.disposition:
                    t3 = threading.Thread(target=worker_disposition, args=(db, transformer, item, ))
                    threads.append(t3)
            for t in threads:
                t.start()

    except KeyboardInterrupt:
        print("\n[!] Exiting...")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()