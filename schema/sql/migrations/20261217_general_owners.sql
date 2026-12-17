BEGIN;
LOCK TABLE public.general IN ACCESS EXCLUSIVE MODE;

CREATE TEMP TABLE general_owner_map (
    id TEXT PRIMARY KEY NOT NULL,
    trader_id TEXT NOT NULL CHECK (trader_id <> '')
) ON COMMIT DROP;

INSERT INTO general_owner_map (id, trader_id)
SELECT item.key, item.trader_id
FROM jsonb_to_recordset($1::jsonb) AS item(key TEXT, trader_id TEXT);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM public.general AS g
        LEFT JOIN general_owner_map AS m ON m.id = g.id
        WHERE m.id IS NULL
    ) THEN
        RAISE EXCEPTION 'general owner manifest has missing keys';
    END IF;
    IF EXISTS (
        SELECT 1 FROM general_owner_map AS m
        LEFT JOIN public.general AS g ON g.id = m.id
        WHERE g.id IS NULL
    ) THEN
        RAISE EXCEPTION 'general owner manifest has unknown keys';
    END IF;
END
$$;

ALTER TABLE public.general ADD COLUMN trader_id TEXT;
UPDATE public.general AS g
SET trader_id = m.trader_id
FROM general_owner_map AS m
WHERE m.id = g.id;
ALTER TABLE public.general ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public.general DROP CONSTRAINT general_pkey;
ALTER TABLE public.general
    ADD CONSTRAINT general_pkey PRIMARY KEY (trader_id, id);
COMMIT;
