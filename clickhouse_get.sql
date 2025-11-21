SELECT
    us_state AS state,
    argMax(cat_id, amount) AS top_category,
    max(amount) AS max_amount
FROM fraud.train
GROUP BY us_state
ORDER BY state;
