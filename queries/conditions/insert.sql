INSERT INTO conditions ("time", location, temperature, humidity)
SELECT *
FROM UNNEST(
  $1::timestamptz[],
  $2::text[],
  $3::float8[],
  $4::float8[]
);