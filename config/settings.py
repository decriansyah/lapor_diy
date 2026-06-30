KAFKA_CONFIG = {
    'topic': 'lapor-jogja-prov',
    'bootstrap_servers': ['kafka01.prod.bt:9092', 'kafka02.prod.bt:9092', 'kafka03.prod.bt:9092', 'kafka04.prod.bt:9092'],
    'group_id': 'lapor-jogja-prov-new-group',
    'auto_offset_reset': 'earliest'
}

DB_CONFIG = {
    "user": "de_decri",
    "password": "wYtSwdjLnX", 
    "database": "aduhmas_general",
    "host": "10.12.0.110",
    "port": 5432
}