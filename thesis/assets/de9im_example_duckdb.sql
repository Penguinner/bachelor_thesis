SELECT COUNT(*)
FROM (
    SELECT osm_id 
    FROM planet_osm_point 
    WHERE <DE9IM-function>(geometry, ST_GeomFromText('<WKT-Literal>')) 
    UNION SELECT osm_id 
    FROM planet_osm_line 
    WHERE <DE9IM-function>(geometry, ST_GeomFromText('<WKT-Literal>')) 
    UNION SELECT osm_id 
    FROM planet_osm_polygon 
    WHERE <DE9IM-function>(geometry, ST_GeomFromText('<WKT-Literal>'))
) AS subquery;