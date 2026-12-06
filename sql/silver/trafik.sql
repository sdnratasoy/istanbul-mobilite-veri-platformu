.pager off
-- Oturum 4 ödevi | Trafik silver tablosu: Ocak'ın backfill'i ve API'nin iki günü
-- Çalıştırma: DuckDB'de .read sql/silver/trafik.sql

-- Adım 1: API yanıtlarının tipli görünümü. trafik_1_subat ve trafik_2_subat klasörlerini okur.
CREATE OR REPLACE VIEW trafik_api AS
SELECT r.DATE_TIME::TIMESTAMP AS DATE_TIME,
       r.GEOHASH,
       r.LATITUDE::DOUBLE AS LATITUDE,
       r.LONGITUDE::DOUBLE AS LONGITUDE,
       r.MINIMUM_SPEED::BIGINT AS MINIMUM_SPEED,
       r.MAXIMUM_SPEED::BIGINT AS MAXIMUM_SPEED,
       r.AVERAGE_SPEED::BIGINT AS AVERAGE_SPEED,
       r.NUMBER_OF_VEHICLES::BIGINT AS NUMBER_OF_VEHICLES,
       parse_filename(filename) AS _kaynak_dosya,
       strptime(left(parse_filename(filename), 16), '%Y-%m-%dT%H-%M') AS _cekim_zamani
FROM (SELECT unnest(result.records) AS r, filename
      FROM read_json(['veri/api/trafik_1_subat/*.json',
                      'veri/api/trafik_2_subat/*.json'], filename = true));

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
    _cekim_zamani TIMESTAMP)
PARTITIONED BY (month(DATE_TIME));

-- Adım 3: Ocak'ın backfill'i. lake.bronze.trafik tablosunun Ocak satırları MERGE ile gelir.
MERGE INTO lake.silver.trafik AS h
USING (
    SELECT DATE_TIME::TIMESTAMP AS DATE_TIME,
           GEOHASH,
           LATITUDE::DOUBLE AS LATITUDE,
           LONGITUDE::DOUBLE AS LONGITUDE,
           MINIMUM_SPEED::BIGINT AS MINIMUM_SPEED,
           MAXIMUM_SPEED::BIGINT AS MAXIMUM_SPEED,
           AVERAGE_SPEED::BIGINT AS AVERAGE_SPEED,
           NUMBER_OF_VEHICLES::BIGINT AS NUMBER_OF_VEHICLES,
           _kaynak_dosya,
           _yukleme_zamani::TIMESTAMP AS _cekim_zamani
    FROM lake.bronze.trafik
    WHERE _kaynak_dosya = 'trafik_2024_01.csv.gz'
    QUALIFY row_number() OVER (PARTITION BY DATE_TIME, GEOHASH
                               ORDER BY _yukleme_zamani DESC) = 1
) AS k
ON h.DATE_TIME = k.DATE_TIME AND h.GEOHASH = k.GEOHASH
WHEN MATCHED AND k._cekim_zamani > h._cekim_zamani THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;

-- Adım 4: API kayıtları MERGE ile gelir.
MERGE INTO lake.silver.trafik AS h
USING (
    SELECT *
    FROM trafik_api
    QUALIFY row_number() OVER (PARTITION BY DATE_TIME, GEOHASH
                               ORDER BY _cekim_zamani DESC) = 1
) AS k
ON h.DATE_TIME = k.DATE_TIME AND h.GEOHASH = k.GEOHASH
WHEN MATCHED AND k._cekim_zamani > h._cekim_zamani THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;

-- Adım 5: kontrol. Döneme göre satır ve araç sayısı; snapshot sayısı.
SELECT CASE WHEN DATE_TIME < TIMESTAMP '2024-02-01' THEN 'Ocak'
            ELSE day(DATE_TIME)::VARCHAR || ' Şubat' END AS donem,
       count(*) AS satir,
       sum(NUMBER_OF_VEHICLES) AS arac
FROM lake.silver.trafik
GROUP BY ALL
ORDER BY min(DATE_TIME);

SELECT count(*) AS snapshot FROM iceberg_snapshots('lake.silver.trafik');

-- İleri görev: iki sayfada birden duran kayıtlar (40 ölçüm) ve geldikleri dosyalar.
SELECT _cekim_zamani, DATE_TIME, GEOHASH, count(*) AS adet
FROM trafik_api
GROUP BY ALL
HAVING count(*) > 1
ORDER BY DATE_TIME, GEOHASH;

SELECT a.DATE_TIME, a.GEOHASH, a._kaynak_dosya
FROM trafik_api a
JOIN (SELECT _cekim_zamani, DATE_TIME, GEOHASH
      FROM trafik_api GROUP BY ALL HAVING count(*) > 1) t
  USING (_cekim_zamani, DATE_TIME, GEOHASH)
ORDER BY a.DATE_TIME, a.GEOHASH, a._kaynak_dosya;