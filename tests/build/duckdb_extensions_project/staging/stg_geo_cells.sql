-- spatial is a core extension, h3 is a community extension
SELECT
  ST_AsText(ST_Point(1, 2)) AS point_wkt,
  h3_latlng_to_cell(37.77, -122.41, 9) AS h3_cell
