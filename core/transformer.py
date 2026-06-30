# core/transformer.py
from datetime import datetime

class AduanTransformer:
    def __init__(self):
        self.status_map = {
            "0": "Arsip", "1": "Baru", "2": "Telah dibaca",
            "3": "Telah Direspon", "4": "Selesai", "5": "Belum didisposisikan"
        }

    def _clean_timestamp(self, date_str):
        if not date_str or not isinstance(date_str, str):
            return None
        if date_str.startswith('-') or date_str.startswith('0000'):
            return None
        return date_str

    def _parse_custom_date(self, date_str):
        if not date_str: return None
        try:
            clean_date = date_str.replace(",", "")
            return datetime.strptime(clean_date, "%d %B %Y %H:%M").strftime("%Y-%m-%d %H:%M:%S")
        except:
            return None

    def transform_aduan(self, raw_json):
        data = raw_json.get("data", {})
        user = data.get("user") or {}
        cat = data.get("kategori") or {}
        
        return {
            "crawling_time": self._clean_timestamp(raw_json.get("crawling_at")),
            "complaint_id": data.get("id_aduan"),
            "created_time": self._parse_custom_date(data.get("created_at")),
            "media": data.get("device"),
            "complaint_title": data.get("title"),
            "complaint_detail": data.get("teks"),
            "response_time": data.get("response_time"),
            "complaint_status": self.status_map.get(str(data.get("status")), "Baru"),
            "agency_name": data.get("nama_opd"),
            "user_id": str(user.get("id_user", "")),
            "username": user.get("name"),
            "complaint_category": cat.get("name"),
            "category_id": str(cat.get("id_kategori", "")),
            "row_index": str(data.get("DT_RowIndex", "")),
            "type": raw_json.get("type"), 
            "complain_ticket": data.get("nomor"),
            "response_time_label": data.get("response_time_label")
        }

    def transform_response(self, raw_json):
        data = raw_json.get("data", {})
        results = []
        
        for t in data.get("tanggapan_items", []):
            results.append({
                "complaint_id": data.get("id_aduan"),
                "response_id": str(t.get("id_tanggapan_aduan")),
                "response_created_time": self._clean_timestamp(t.get("waktu")),
                "response": t.get("isi"),
                "responder_username_id": str(t.get("id_user")),
                "responder_username": t.get("oleh"),
                "status_response": data.get("status_response"),
                "response_type": str(t.get("tipe")),
                "incident": data.get("peristiwa"),
                "complain_ticket": data.get("nomor"),
                "response_status": data.get("status")
            })
        return results

    def transform_disposition(self, raw_json):
        data = raw_json.get("data", {})
        results = []
        
        for d in data.get("disposisi", []):
            unit = d.get("unit") or {}
            results.append({
                "disposition_id": str(d.get("id_disposisi_aduan")),
                "complaint_id": data.get("id_aduan"),
                "unit_id": str(d.get("id_unit")),
                "user_id": str(d.get("id_user")),
                "disposition_detail": d.get("keterangan"),
                "created_time": self._clean_timestamp(d.get("created_at")),
                "updated_time": self._clean_timestamp(d.get("updated_at")),
                "deleted_time": self._clean_timestamp(d.get("deleted_at")),
                "agency_name": unit.get("name"), 
                "agency_unit": str(unit.get("id_unit", "")), 
                "complain_ticket": data.get("nomor")
            })
        return results