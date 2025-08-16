SELECT DISTINCT ON (location)
  "time" AS time,
  location,
  temperature,
  humidity
FROM conditions
WHERE location = ANY($1)
ORDER BY location, "time" DESC;