
-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma

-- Adım 1. lake.gold.kopru_haftalik tablosu

CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT
    b.kopru,
    b.tarih,
    b.saat,
    b.ort_arac,
    g.ort_arac AS gecen_hafta,
    ROUND(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
    ON b.kopru = g.kopru
   AND b.saat = g.saat
   AND g.tarih = DATE_SUB(b.tarih, 7);


-- Adım 2. Bakım ekibinin sorusu

SELECT
    kopru,
    ROUND(AVG(ABS(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;


-- Performans notu

-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti?

-- Cevap: Spark, Physical Plan bölümünde BroadcastHashJoin
-- stratejisini seçmiştir. BuildRight ile sağ taraftaki tabloyu
-- broadcast ederek birleştirme işlemini gerçekleştirmektedir.





-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor?

-- Cevap: lake.gold.kopru_haftalik tablosu 1 dosyadan
-- oluşmaktadır. Ortalama dosya boyutu 260,9 KB'dır.
-- Partition eklemem; çünkü tablo yalnızca 37.226 satır
-- ve tek dosyadan oluşmaktadır. Partition oluşturmak
-- gereksiz dosya ve bölüm yönetimi yükü getirebilir.





-- 3. Bakım ekibi hangi köprüye en az güvenebilir?

-- Cevap: Yavuz Sultan Selim Köprüsü.
-- Saat 03.00 için ortalama mutlak haftalık değişim 13,1'dir.


