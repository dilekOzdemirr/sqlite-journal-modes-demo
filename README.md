# SQLite Journal Modları: DELETE vs WAL vs MEMORY

SQLite'ın üç journal modunu (DELETE, WAL, MEMORY) hız, eşzamanlılık ve çökme
güvenliği açısından karşılaştıran çalıştırılabilir demo.

Veri seti yoktur: tüm veriler script içinde **sentetik olarak** üretilir
(`make_rows()` fonksiyonu, sabit seed = 42, tekrar üretilebilir).

## Nasıl çalıştırılır

```bash
python demo.py            # tam çalıştırma: her ölçüm 3 kez, ortalama alınır (~5 dk)
python demo.py --quick    # canlı demo için kısa sürüm (~30 sn)
```

Tam çalıştırma sonuçları `results/` klasörüne, `--quick` sonuçları `results_quick/`
klasörüne yazılır (böylece raporlanan sonuçlar canlı demoda değişmez).

Gereksinimler: Python 3.8+ (hazır `sqlite3` modülü). Grafikler için `matplotlib`:

```bash
pip install -r requirements.txt
```

Diğer seçenekler:

```bash
python demo.py --only files,crash     # sadece bazı deneyler
python demo.py --runs 5               # tekrar sayısı
python demo.py --extra-modes          # hız testine TRUNCATE, PERSIST, OFF da eklenir
```

## Deneyler

| # | Deney | Ne yapılıyor | Ölçülen |
|---|---|---|---|
| 1a | Toplu yazma | 100.000 satır **tek transaction** içinde | süre (sn) |
| 1b | Sık commit | 5.000 satır, **her satırdan sonra COMMIT** | transaction/sn |
| 1c | `PRAGMA synchronous` | 1b testi `FULL` ve `NORMAL` ile | transaction/sn |
| 2 | Eşzamanlılık | 1 yazıcı sürekli yazarken 3 okuyucu okur (ayrı process'ler, `timeout=0`) | okuma/sn, `database is locked` sayısı |
| 3 | Çökme | Büyük bir transaction'ın ortasında process `os._exit(1)` ile öldürülür (kill -9 benzeri). `cache_size=10` ile değişen sayfalar diske taşar | `PRAGMA integrity_check`, satır sayısı, `sum(amount)` kontrolü |
| 4 | Dosya gözlemi | Bağlantı açıkken / transaction sırasında / commit sonrası / kapatınca hangi yardımcı dosyalar var | `-journal`, `-wal`, `-shm` |
| 5 | Grafikler | Sonuçlar matplotlib ile çizilir | `results/*.png` |

Çökme testinde "tutarlı" sayılmak için üç şart da sağlanmalı: `integrity_check = ok`,
satır sayısı ve `sum(amount)` transaction başlamadan önceki değerlerle aynı.

## Çıktılar (`results/`)

| Dosya | İçerik |
|---|---|
| `summary.md` | Tüm sonuç tabloları (slayta kopyalanabilir) |
| `speed.csv`, `concurrency.csv`, `crash.csv`, `crash_detail.csv`, `files.csv` | Ham sonuçlar |
| `1a_bulk_insert.png`, `1b_commit_each.png`, `1c_synchronous.png`, `2_concurrency.png`, `3_crash.png` | Grafikler |

Repodaki `results/` klasörü örnek bir çalıştırmanın çıktısıdır (bkz. `summary.md`
başındaki ortam bilgisi). Sayılar donanıma ve işletim sistemine göre değişir,
ama modlar arasındaki sıralama aynı kalmalıdır.

## Notlar

- **MEMORY bozulması her seferinde garanti değildir.** Bozulmanın görülmesi, çökme anında
  değişmiş sayfaların veritabanı dosyasına yazılmış olmasına bağlıdır. Küçük `cache_size`
  bu ihtimali çok artırır.
- `os._exit` process çökmesini taklit eder; elektrik kesintisini taklit etmez.
  Elektrik kesintisinde `PRAGMA synchronous` ayarı (fsync) da belirleyici olur.
- WAL ağ dosya sistemlerinde (NFS/SMB) desteklenmez, çünkü `-shm` paylaşımlı belleği
  tüm okuyucuların aynı makinede olmasını gerektirir.
- `journal_mode=WAL` veritabanı dosyasına kalıcı yazılır; `MEMORY` ise sadece o bağlantı
  için geçerlidir.
