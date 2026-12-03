-- Falha se a gold ficar vazia ou sem uma das plataformas
-- (ex.: usuário errado ou datas convertidas errado no staging).
SELECT esperada.platform
FROM (VALUES ('chess_com'), ('lichess')) AS esperada(platform)
LEFT JOIN {{ ref('gold_rating_evolution') }} AS gold USING (platform)
GROUP BY esperada.platform
HAVING COUNT(gold.platform) = 0
