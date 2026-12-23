## Struktur Folder

```text
.
├── .env.example              # Template konfigurasi environment
├── requirements.txt          # Daftar dependensi Python
├── integration-failed.py     # File 1: monitor integrasi status ERROR & kirim alert (Telegram / WA)
```

---

## Persyaratan Sistem & Instalasi

### Lingkungan Python
Pastikan **Python 3.10** atau versi di atasnya telah terinstal. Instal modul yang dibutuhkan dengan salah satu cara berikut:

**Instalasi langsung via `pip`:**
```bash
python -m pip install --upgrade pip
pip install requests python-dotenv
```

**Atau menggunakan `requirements.txt`:**
```bash
pip install -r requirements.txt
```

---

### Menjalankan Per File
```bash
python -u integration-failed.py
```
