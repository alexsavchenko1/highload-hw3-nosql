INSERT INTO events
SELECT
    toDateTime('2026-10-01 00:00:00', 'UTC')
        + rand(1) % 7948800 AS event_time,
    multiIf(
        event_weight < 40, 'view',
        event_weight < 70, 'click',
        event_weight < 85, 'add_to_cart',
        event_weight < 95, 'purchase',
        'refund'
    ) AS event_type,
    number % 100000 + 1 AS user_id,
    ['RU', 'US', 'DE', 'FR', 'GB'][rand(3) % 5 + 1] AS country,
    if(
        event_weight < 70,
        toDecimal64(0, 2),
        toDecimal64(least(rand(4) % 100000, rand(5) % 100000), 2) / 100
    ) AS amount
FROM
(
    SELECT
        number,
        rand(2) % 100 AS event_weight
    FROM numbers(10000000)
);
