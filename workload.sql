-- Записи одного пользователя.
SELECT id, user_id, payload FROM events WHERE user_id = 42;

-- Последние записи пользователя и категории.
SELECT id, created_at, payload FROM events WHERE user_id = 42 ORDER BY created_at DESC LIMIT 20;
SELECT id, created_at, payload FROM events WHERE category_id = 3 ORDER BY created_at DESC LIMIT 50;

-- Поиск по первичному ключу. Индекс уже есть.
SELECT id, payload FROM events WHERE id = 42;
