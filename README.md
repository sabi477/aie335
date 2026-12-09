# AIE 335 — Data Pipelines and Infrastructure

This repository contains the laboratory implementations for AIE 335 (Data Pipelines and Infrastructure) at Akdeniz University.

---

## Lab 01 — First Pipeline
A simple linear batch pipeline extracting data from the DummyJSON API in a single request, loading it into DuckDB, transforming cart items and product categories, and exporting summary reports.

---

## Lab 02 — Extraction: A Real Extractor

In Lab 02, the naive single-request extractor is replaced with a resilient, production-ready extractor adhering to core data architecture principles.

### Key Architecture Features
1. **Batch Architecture (Pagination):**
   - Extracts data page-by-page using `limit` and `skip` parameters (`PAGE_SIZE = 30`).
   - Lands each page untouched in the raw zone under `raw/<source>/<date>/page_XXXX.json`.
2. **Plan for Failure (Retries & Exponential Backoff):**
   - HTTP requests employ exponential backoff (`BACKOFF = 1s, 2s, 4s`) on retryable errors (`429`, `500`, `502`, `503`, `504`) and connection/timeout failures.
   - Non-retryable errors (e.g. `400`, `404`) fail fast with informative logging.
3. **Resilience & Idempotency (The 48-Hour Pipeline):**
   - Each page is written first as a temporary file (`.tmp`) and atomically renamed (`.json`) once fully written.
   - Already downloaded pages are detected and skipped upon re-running, allowing interrupted pipelines to resume seamlessly.
4. **Data Minimization & Compliance (GDPR / KVKK):**
   - For customer data (`/users`), only `id` and `address` (2 of 28 fields) are extracted. Sensitive information such as passwords, SSNs, and credit card numbers never leave the source system.
5. **Polite Client (Rate Limit Handling):**
   - Checks the `x-ratelimit-remaining` header after each successful request and pauses for 10 seconds if fewer than 10 requests remain.
6. **Data Quality & Lineage:**
   - Appends metadata per page (timestamp, source URL, local path, row count) to `raw/_manifest.csv`.
   - Dual completeness checks: `extract.py` validates row count against source-reported `total`, and `load.py` validates `max(total)` against loaded DuckDB table rows.

### How to Run
```bash
cd Lab02
./run.sh
```

---

## Part C — Deneyler ve Teorik Sorular

### C1 · Kullanıcı Verileri (`revenue_by_state`)
`transform.sql` dosyasına `revenue_by_state` tablosu eklendi. Bu tabloda müşterilerin eyaletleri gruplandı, her eyalette alışveriş yapan tekil müşteri sayısı sayıldı ve indirimler düşüldükten sonraki toplam ciro hesaplandı. Sonuçlar en yüksek cirodan başlayacak şekilde sıralandı ve `serve.py` ile hem terminale basılıp hem de `output/revenue_by_state.csv` dosyasına aktarıldı.

### C2 · Kibar İstemci (Rate Limit Kontrolü)
`extract.py` dosyasındaki `fetch()` fonksiyonuna API'den gelen yanıt başlıklarını inceleme özelliği eklendi. Her başarılı yanıtta `x-ratelimit-remaining` başlığı okunur. Eğer kalan istek hakkı 10'un altına düşmüşse, API sunucusunu zorlamamak adına kod 10 saniye boyunca bekler ve ardından devam eder.

Bu davranışı yüzlerce istek atmadan test etmek için koddaki kontrol sınırını geçici olarak yükseltip ilk istekte beklemesini sağlayabiliriz ya da fonksiyona sahte bir başlık vererek test edebiliriz.

### C3 · Kasıtlı Hata Deneyi (`PAGE_SIZE = 50`)
Sayfa boyutunu 30'dan 50'ye çıkardığımızda `extract.py` dosyasındaki eksiksizlik kontrolü hata vererek boru hattını durdurdu. Ekranda aldığımız 150 sayısının sebebi, klasörde önceden 30'ar satırlık paketler halinde indirilmiş dosyaların bulunmasıydı. Kod sayfaları atlarken 50'şer ilerlediği için 5 adımda toplam sayı olan 208'i aştığını düşündü ve döngüyü erken bitirdi. Sonuçta elimizde 5 sayfadan toplam 150 satır kaldı ve kontrol mekanizması bu farkı görüp eksik veriyle devam etmeyi engelledi.

---

### README'de Cevaplanması İstenen Teorik Sorular

#### 1. `limit=0` ile her şeyi tek istekte almak varken çıkarıcı neden sayfa sayfa okur? İki neden veriniz.
Tek seferde milyonlarca satır veriyi çekmeye çalıştığımızda internet koparsa veya sunucu hata verirse bütün indirme boşa gider ve her şeye en baştan başlamak zorunda kalırız. Sayfa sayfa çektiğimizde ise gelen her parça anında diske kaydedilir. Böylece işlem yarıda kesilse bile sistemi yeniden başlattığımızda baştan başlamaz, doğrudan eksik kalan sayfadan indirmeye devam edebiliriz.

Ayrıca bütün veriyi tek bir pakette istemek hem kendi bilgisayarımızın belleğini aşırı doldurur hem de karşı tarafın sunucusunu çok yorarak zaman aşımı hatalarına yol açar. Veriyi küçük parçalar halinde almak sistemi yormamak açısından çok daha güvenlidir.

#### 2. Çıkarıcımız 3. sayfadayken bir müşteri yeni sepet oluşturursa veya sepetini silerse ne ters gidebilir? Eksiksizlik kontrollerimiz bunu anlar mı? Hangi kontrol anlar?
Sayfaları gezerken araya yeni bir sepet eklenirse arkadaki satırlar aşağı kayar. Bu yüzden bir önceki sayfada aldığımız bir kaydı yeni sayfada tekrar çekebiliriz ve aynı veri elimizde iki defa yer almış olur. Eğer biri sepetini silerse bu sefer satırlar yukarı kayacağı için, aslında almamız gereken bir sepeti hiç fark etmeden atlayabiliriz ve veri kaybı yaşanır.

Bizim yazdığımız eksiksizlik kontrolü bu durumu her zaman yakalayamaz. Örneğin işlem sürerken aynı anda hem bir sepet eklenip hem de bir sepet silinirse toplam sayı değişmeyeceği için kod verinin eksiksiz olduğunu düşünür ama tablomuz hatalı dolar.

Bunu tespit etmek için tablodaki ID değerlerinin benzersiz olup olmadığını sayan bir kontrol yazabiliriz. Ancak bu sorunu kökten çözmenin en doğru yolu limit ve skip yerine verileri ID sırasına göre çekmektir.

#### 3. Bir müşteri "hakkımdaki bütün verileri silin" dediğinde ve raw bölgesi değiştirilemez (immutable) olduğunda ne yapılır? B4 adımı bu problemi nasıl küçülttü?
Ham veri klasöründeki dosyaların içeriğini doğrudan değiştirmek veya satır silmek veri bütünlüğü kuralına aykırıdır. Bunun yerine müşteri verileri sisteme girerken kişiye özel bir anahtarla şifrelenir. Müşteri silme istediğinde sadece onun şifre anahtarı silinir. Dosya orada kalsa bile anahtar olmadığı için içindeki veriler artık çözülemez hale gelir. Bir diğer seçenek ise belirli aralıklarla o müşteriyi dışarıda bırakıp temiz yeni bir dosya üretmektir.

B4 adımında ise henüz indirme aşamasındayken kullanıcılara ait şifre, kredi kartı ve kimlik numarası gibi 26 gereksiz alanı hiç almadık; sadece işimize yarayan id ve adres bilgilerini çektik. Elimizde hiç tutmadığımız bir veriyi korumak ya da silmek zorunda da kalmadığımız için bu sorun baştan çok daha küçük hale geldi.

#### 4. Kendi çıkarıcımızı tutmak (Build) için bir neden, hazır bir araca (Buy) geçmek için bir neden veriniz.
Kendi yazdığımız çıkarıcıyı kullanmaya devam etmenin en büyük avantajı maliyetsiz ve tam kontrolümüzde olmasıdır. Tek bir basit API için dışarıdaki ücretli araçlara para vermeye gerek kalmaz ve kod üzerinde istediğimiz değişikliği anında yapabiliriz.

Hazır bir araca geçmenin nedeni ise veri kaynağı sayısı arttığında ortaya çıkan bakım yüküdür. Şirkette onlarca farklı API'den veri çekmeye başladığımızda her birinin değişen yapısıyla, şifresiyle ve teknik sorunlarıyla uğraşmak ekibin bütün vaktini çalar. Veri ekibinin asıl amacı analiz yapıp şirkete değer katmak olduğu için bu rutin veri taşıma işlerini Airbyte gibi hazır toollara devretmek ekibe büyük zaman kazandırır.
---

## Lab 04 — Ingestion: Batch from an API, and a Stream

- **Batch (Part B):** `openlibrary_extract.py` pulls a subject from the Open Library REST API, paginates twice (works, then each author's works), stays polite (1 request/s, `User-Agent`, retries with back-off on `429`/`5xx`), and lands the answers untouched in `raw/openlibrary/<date>/` with a manifest line (ELT).
- **Streaming (Part C):** on simulated AWS (moto) — Kinesis producer/consumer, then a streaming ETL (`consumer.py` + `etl.py`) that adds four fields to each user session and routes it to a USA or an international stream, delivered to two S3 buckets via Firehose.
- **Part E:** `--subject` / `--max-authors` arguments, a checkpointed consumer (`AFTER_SEQUENCE_NUMBER`, each session sent once) and a dead-letter bucket for failed records.

Details and answers: [Lab04/README.md](Lab04/README.md).

---

## Lab 05 — DataOps and Orchestration

- **Terraform (Part B):** the data lake bucket (versioned, never public) as code, through a module, with the state in an S3 backend on simulated AWS (moto).
- **Great Expectations (Part C):** `products_suite` (`id` unique, `price` not null, `rating` 0–5), one batch per category (24/24 pass), a checkpoint and Data Docs.
- **CI (Part D):** `.github/workflows/lab05.yml` runs `lab05/tests` with pytest at every push.
- **Airflow (Parts E–G):** `carts_daily` (catch-up, a planted 404 bug found in the logs), `lake_pipeline` (bronze → silver with task groups, a Variable, templates and XCom), then a quality gate, a DuckDB warehouse and a publish/notify branch with a 5 % reconciliation.
- **H2:** a CloudWatch metric from `notify`, and a gate against the mean of the last seven published days.

Details and answers: [Lab05/README.md](Lab05/README.md).
