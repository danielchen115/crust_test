SELECT "time", location, temperature, humidity
FROM conditions
WHERE "time" >= $1
  AND "time" <  $2
  AND location = ANY($3)
ORDER BY "time" ASC;