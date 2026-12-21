SELECT DISTINCT ON (a1.key)
       a1.key  AS author_id,
       a2.key  AS co_author_id,
       COUNT(*)       AS count_paper
FROM PublicationAuthors pa1
JOIN PublicationAuthors pa2
  ON  pa2.publication_id = pa1.publication_id
  AND pa2.author_id     <> pa1.author_id
JOIN Authors AS a1 ON a1.key = pa1.author_id
JOIN Authors AS a2 ON a2.key = pa2.author_id
GROUP BY a1.key, a2.key
ORDER BY a1.key, COUNT(*) DESC;