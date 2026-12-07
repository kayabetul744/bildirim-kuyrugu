# Bildirim Kuyruğu

Beğeni, yorum ve takip olaylarını kuyrukta işleyip tek bildirimde toplayan servis. **Python, FastAPI, Redis Streams, PostgreSQL.**

Asıl soru: *İşçi yarıda çökerse bildirim kaybolur mu, iki kez gider mi?* İkisi de olmamalı.

![Çökme denemesi](docs/cokme-denemesi.png)

## Çalıştırma

```bash
docker compose up --build
docker compose up -d --scale worker=4   # işçi sayısını artır
```

API `http://localhost:8083`, Swagger `http://localhost:8083/docs`.

```bash
docker compose run --rm test     # gerçek PostgreSQL ve Redis üzerinde testler
docker compose run --rm newman   # Postman koleksiyonu
docker compose run --rm bench    # ölçüm (mevcut veriyi siler)
```

## Olayın yolu

```mermaid
flowchart LR
  A[API] -->|olay| O[(outbox<br/>PostgreSQL)]
  O --> T[Taşıyıcı] --> S[[Redis Stream]]
  S --> W1[İşçi 1] & W2[İşçi 2] & W3[İşçi n]
  W1 & W2 & W3 -->|tek işlem| N[(bildirim +<br/>işlenen olay izi)]
  S -. 5 başarısız deneme .-> D[[Ölü olaylar]]
  D -. yeniden dene .-> S
```

| Dosya | Görevi |
|---|---|
| `app/main.py` | HTTP uç noktaları |
| `app/relay.py` | Outbox'tan Redis akışına taşıma |
| `app/worker.py` | Okuma, yeniden deneme, ölü olaylar |
| `app/schema.sql` | Tablolar, kısmi ve tekil indeksler |

## Kararlar

- **Transactional outbox.** API olayı yalnızca PostgreSQL'e yazar. Redis kapalıyken de olay kabul edilir, sonra taşınır.
- **En az bir kez teslim, bir kez etki.** Olay izi ve bildirim aynı veritabanı işleminde yazılır. Tekrar gelen olay izde takılır.
- **Çöken işçinin işi devralınır.** Onaylanmayan olaylar `XPENDING` ve `XCLAIM` ile başka işçiye geçer. Bekleme her denemede ikiye katlanır.
- **Bozuk olay kuyruğu tıkamaz.** Beş denemeden sonra ölü olaylar akışına ayrılır ve oradan yeniden denenebilir. Biçimi bozuk olay hiç yeniden denenmez.
- **Toplama veritabanı kuralıdır.** Okunmamış bildirimler için kısmi tekil indeks: "efe ve 2 kişi daha gönderini beğendi".
- **Okunmamış sayısı önbelleklidir.** Yeni bildirimde ve okundu işaretinde silinir.

## Ölçüm

20.000 olay, outbox'a yazılmasından bildirime dönüşmesine kadar. Bütün süreçler aynı dizüstü bilgisayarda.

| İşçi | Süre | Olay/sn |
|---:|---:|---:|
| 1 | 12,0 sn | 1.663 |
| 4 | 6,0 sn | 3.356 |

Dört işçi dört kat hız vermiyor: bütün işçiler aynı PostgreSQL'e yazıyor ve olaylar tek tek işleniyor. Bir sonraki adım olayları toplu yazmak olurdu.

## Sınırlar

- Telefon bildirimi ya da e-posta gönderimi yoktur; servis uygulama içi bildirimi üretir.
- `outbox` ve `processed_events` tabloları için eski kayıt temizliği eklenmelidir.
- `/internal` uç noktaları dışarıya açılmamalıdır. `X-User` başlığını öndeki geçit ekler: [api-gecidi](https://github.com/kayabetul744/api-gecidi).
