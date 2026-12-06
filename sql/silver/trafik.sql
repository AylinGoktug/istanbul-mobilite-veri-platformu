.pager off
-- Oturum 4 ödevi | Trafik silver tablosu: Ocak'ın backfill'i ve API'nin iki günü
-- Çalıştırma: DuckDB'de .read sql/silver/trafik.sql
-- Dosya kendi başına çalışır: kullandığı görünümü ve tabloyu kendisi tanımlar.
-- Dosya ikinci kez çalıştığında tablo değişmez: satır sayısı, araç toplamı ve snapshot sayısı aynı kalır.
-- Dosya lake.silver.trafik tablosunu silmez; tablo yoksa kurar.
-- Ödevin adımları ödev belgesinde ve oturumlar/04/OKU-BENI.md dosyasının "Ödev" bölümündedir.


-- Adım 1: API yanıtlarının tipli görünümü. veri/api/trafik_1_subat ve veri/api/trafik_2_subat klasörlerinin
-- bütün dosyalarını okur.

CREATE OR REPLACE VIEW trafik_api AS
SELECT
    r.DATE_TIME::TIMESTAMP AS DATE_TIME,
    r.GEOHASH,
    r.LATITUDE::DOUBLE AS LATITUDE,
    r.LONGITUDE::DOUBLE AS LONGITUDE,
    r.MINIMUM_SPEED::BIGINT AS MINIMUM_SPEED,
    r.MAXIMUM_SPEED::BIGINT AS MAXIMUM_SPEED,
    r.AVERAGE_SPEED::BIGINT AS AVERAGE_SPEED,
    r.NUMBER_OF_VEHICLES::BIGINT AS NUMBER_OF_VEHICLES,
    parse_filename(filename) AS _kaynak_dosya,
    strptime(
        left(parse_filename(filename), 16),
        '%Y-%m-%dT%H-%M'
    ) AS _cekim_zamani
FROM (
    SELECT
        unnest(result.records) AS r,
        filename
    FROM read_json(
        [
            'veri/api/trafik_1_subat/*.json',
            'veri/api/trafik_2_subat/*.json'
        ],
        filename = true
    )
);




-- Adım 2: silver trafik tablosu. Yoksa kurulur.


CREATE TABLE IF NOT EXISTS lake.silver.trafik (
    DATE_TIME TIMESTAMP,
    GEOHASH VARCHAR,
    LATITUDE DOUBLE,
    LONGITUDE DOUBLE,
    MINIMUM_SPEED BIGINT,
    MAXIMUM_SPEED BIGINT,
    AVERAGE_SPEED BIGINT,
    NUMBER_OF_VEHICLES BIGINT,
    _kaynak_dosya VARCHAR,
    _cekim_zamani TIMESTAMP
)
PARTITIONED BY (month(DATE_TIME));



-- Adım 3: Ocak'ın backfill'i. lake.bronze.trafik tablosunun Ocak satırları MERGE ile gelir.

MERGE INTO lake.silver.trafik AS hedef
USING (
    SELECT
        DATE_TIME,
        GEOHASH,
        LATITUDE,
        LONGITUDE,
        MINIMUM_SPEED,
        MAXIMUM_SPEED,
        AVERAGE_SPEED,
        NUMBER_OF_VEHICLES,
        _kaynak_dosya,
        _cekim_zamani
    FROM (
        SELECT
            DATE_TIME,
            GEOHASH,
            LATITUDE,
            LONGITUDE,
            MINIMUM_SPEED,
            MAXIMUM_SPEED,
            AVERAGE_SPEED,
            NUMBER_OF_VEHICLES,
            _kaynak_dosya,
            _cekim_zamani,
            ROW_NUMBER() OVER (
                PARTITION BY DATE_TIME, GEOHASH
                ORDER BY _cekim_zamani DESC
            ) AS sira
        FROM (
            SELECT
                DATE_TIME,
                GEOHASH,
                LATITUDE,
                LONGITUDE,
                MINIMUM_SPEED,
                MAXIMUM_SPEED,
                AVERAGE_SPEED,
                NUMBER_OF_VEHICLES,
                _kaynak_dosya,
                _yukleme_zamani::TIMESTAMP AS _cekim_zamani
            FROM lake.bronze.trafik
            WHERE _kaynak_dosya = 'trafik_2024_01.csv.gz'
        ) AS ocak_kaynak
    ) AS sirali_kayitlar
    WHERE sira = 1
) AS kaynak
ON hedef.DATE_TIME = kaynak.DATE_TIME
AND hedef.GEOHASH = kaynak.GEOHASH

WHEN MATCHED
    AND kaynak._cekim_zamani > hedef._cekim_zamani
THEN UPDATE SET
    LATITUDE = kaynak.LATITUDE,
    LONGITUDE = kaynak.LONGITUDE,
    MINIMUM_SPEED = kaynak.MINIMUM_SPEED,
    MAXIMUM_SPEED = kaynak.MAXIMUM_SPEED,
    AVERAGE_SPEED = kaynak.AVERAGE_SPEED,
    NUMBER_OF_VEHICLES = kaynak.NUMBER_OF_VEHICLES,
    _kaynak_dosya = kaynak._kaynak_dosya,
    _cekim_zamani = kaynak._cekim_zamani

WHEN NOT MATCHED
THEN INSERT (
    DATE_TIME,
    GEOHASH,
    LATITUDE,
    LONGITUDE,
    MINIMUM_SPEED,
    MAXIMUM_SPEED,
    AVERAGE_SPEED,
    NUMBER_OF_VEHICLES,
    _kaynak_dosya,
    _cekim_zamani
)
VALUES (
    kaynak.DATE_TIME,
    kaynak.GEOHASH,
    kaynak.LATITUDE,
    kaynak.LONGITUDE,
    kaynak.MINIMUM_SPEED,
    kaynak.MAXIMUM_SPEED,
    kaynak.AVERAGE_SPEED,
    kaynak.NUMBER_OF_VEHICLES,
    kaynak._kaynak_dosya,
    kaynak._cekim_zamani
);



-- Adım 4: API kayıtları MERGE ile gelir.

MERGE INTO lake.silver.trafik AS hedef
USING (
    SELECT
        DATE_TIME,
        GEOHASH,
        LATITUDE,
        LONGITUDE,
        MINIMUM_SPEED,
        MAXIMUM_SPEED,
        AVERAGE_SPEED,
        NUMBER_OF_VEHICLES,
        _kaynak_dosya,
        _cekim_zamani
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY DATE_TIME, GEOHASH
                ORDER BY _cekim_zamani DESC
            ) AS sira
        FROM trafik_api
    ) AS sirali
    WHERE sira = 1
) AS kaynak
ON hedef.DATE_TIME = kaynak.DATE_TIME
AND hedef.GEOHASH = kaynak.GEOHASH

WHEN MATCHED
    AND kaynak._cekim_zamani > hedef._cekim_zamani
THEN UPDATE SET
    LATITUDE = kaynak.LATITUDE,
    LONGITUDE = kaynak.LONGITUDE,
    MINIMUM_SPEED = kaynak.MINIMUM_SPEED,
    MAXIMUM_SPEED = kaynak.MAXIMUM_SPEED,
    AVERAGE_SPEED = kaynak.AVERAGE_SPEED,
    NUMBER_OF_VEHICLES = kaynak.NUMBER_OF_VEHICLES,
    _kaynak_dosya = kaynak._kaynak_dosya,
    _cekim_zamani = kaynak._cekim_zamani

WHEN NOT MATCHED
THEN INSERT (
    DATE_TIME,
    GEOHASH,
    LATITUDE,
    LONGITUDE,
    MINIMUM_SPEED,
    MAXIMUM_SPEED,
    AVERAGE_SPEED,
    NUMBER_OF_VEHICLES,
    _kaynak_dosya,
    _cekim_zamani
)
VALUES (
    kaynak.DATE_TIME,
    kaynak.GEOHASH,
    kaynak.LATITUDE,
    kaynak.LONGITUDE,
    kaynak.MINIMUM_SPEED,
    kaynak.MAXIMUM_SPEED,
    kaynak.AVERAGE_SPEED,
    kaynak.NUMBER_OF_VEHICLES,
    kaynak._kaynak_dosya,
    kaynak._cekim_zamani
);




-- Adım 5: kontrol. Güne göre satır ve araç sayısı.

-- Toplam kayıt ve araç sayısı
SELECT
    COUNT(*) AS toplam_kayit,
    SUM(NUMBER_OF_VEHICLES) AS toplam_arac
FROM lake.silver.trafik;

-- Günlük kayıt ve araç sayısı
SELECT
    CAST(DATE_TIME AS DATE) AS tarih,
    COUNT(*) AS kayit_sayisi,
    SUM(NUMBER_OF_VEHICLES) AS toplam_arac
FROM lake.silver.trafik
GROUP BY CAST(DATE_TIME AS DATE)
ORDER BY tarih;

-- Iceberg snapshot sayısı
SELECT
    COUNT(*) AS snapshot_sayisi
FROM iceberg_snapshots('lake.silver.trafik');



-- İLERİ GÖREV 1:
-- 2 Şubat ilk çekiminde birden fazla kez gelen ölçümler

SELECT
    DATE_TIME,
    GEOHASH,
    _cekim_zamani,
    COUNT(*) AS tekrar_sayisi
FROM trafik_api
WHERE _cekim_zamani = TIMESTAMP '2024-02-02 01:10:00'
GROUP BY
    DATE_TIME,
    GEOHASH,
    _cekim_zamani
HAVING COUNT(*) > 1
ORDER BY DATE_TIME, GEOHASH;



-- İLERİ GÖREV 2:
-- Mükerrer ölçümlerin hangi JSON dosyalarında bulunduğu

-- İLERİ GÖREV 2:
-- Mükerrer ölçümlerin hangi JSON dosyalarında bulunduğu

SELECT
    DATE_TIME,
    GEOHASH,
    STRING_AGG(DISTINCT _kaynak_dosya, ', ') AS json_dosyalari,
    COUNT(*) AS tekrar_sayisi
FROM trafik_api
GROUP BY
    DATE_TIME,
    GEOHASH
HAVING COUNT(*) > 1
ORDER BY
    DATE_TIME,
    GEOHASH;


    