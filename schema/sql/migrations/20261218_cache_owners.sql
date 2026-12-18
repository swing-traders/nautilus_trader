LOCK TABLE public."account", public."account_event", public."bar", public."client", public."currency", public."custom", public."general", public."instrument", public."order", public."order_event", public."order_position_index", public."position", public."position_event", public."quote", public."signal", public."strategy", public."trade", public."trader" IN ACCESS EXCLUSIVE MODE;

CREATE TEMP TABLE cache_owner_map (table_name TEXT NOT NULL, key TEXT NOT NULL, trader_id TEXT NOT NULL, PRIMARY KEY (table_name,key,trader_id)) ON COMMIT DROP;
INSERT INTO cache_owner_map SELECT table_name,key,trader_id FROM jsonb_to_recordset($1::jsonb) AS owner(table_name TEXT,key TEXT,trader_id TEXT);

CREATE TEMP TABLE cache_old_account ON COMMIT DROP AS TABLE public."account";
CREATE TEMP TABLE cache_old_client ON COMMIT DROP AS TABLE public."client";
CREATE TEMP TABLE cache_old_strategy ON COMMIT DROP AS TABLE public."strategy";
CREATE TEMP TABLE cache_old_currency ON COMMIT DROP AS TABLE public."currency";
CREATE TEMP TABLE cache_old_instrument ON COMMIT DROP AS TABLE public."instrument";
CREATE TEMP TABLE cache_old_order ON COMMIT DROP AS TABLE public."order";
CREATE TEMP TABLE cache_old_order_event ON COMMIT DROP AS TABLE public."order_event";
CREATE TEMP TABLE cache_old_order_position_index ON COMMIT DROP AS TABLE public."order_position_index";
CREATE TEMP TABLE cache_old_position_event ON COMMIT DROP AS TABLE public."position_event";
CREATE TEMP TABLE cache_old_position ON COMMIT DROP AS TABLE public."position";
CREATE TEMP TABLE cache_old_account_event ON COMMIT DROP AS TABLE public."account_event";
CREATE TEMP TABLE cache_old_trade ON COMMIT DROP AS TABLE public."trade";
CREATE TEMP TABLE cache_old_quote ON COMMIT DROP AS TABLE public."quote";
CREATE TEMP TABLE cache_old_bar ON COMMIT DROP AS TABLE public."bar";
CREATE TEMP TABLE cache_old_signal ON COMMIT DROP AS TABLE public."signal";
CREATE TEMP TABLE cache_old_custom ON COMMIT DROP AS TABLE public."custom";

DO $$
DECLARE constraint_row RECORD;
BEGIN
    FOR constraint_row IN SELECT c.conrelid::regclass AS table_name,c.conname FROM pg_constraint c WHERE c.connamespace='public'::regnamespace AND c.contype='f' AND c.conrelid IN ('public."account"'::regclass, 'public."client"'::regclass, 'public."strategy"'::regclass, 'public."currency"'::regclass, 'public."instrument"'::regclass, 'public."order"'::regclass, 'public."order_event"'::regclass, 'public."order_position_index"'::regclass, 'public."position_event"'::regclass, 'public."position"'::regclass, 'public."account_event"'::regclass, 'public."trade"'::regclass, 'public."quote"'::regclass, 'public."bar"'::regclass, 'public."signal"'::regclass, 'public."custom"'::regclass) LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I',constraint_row.table_name,constraint_row.conname);
    END LOOP;
END $$;

ALTER TABLE public."account" DROP CONSTRAINT "account_pkey";
ALTER TABLE public."account" ADD COLUMN trader_id TEXT;
DELETE FROM public."account";
INSERT INTO public."account" (trader_id,"id") SELECT owner.trader_id,legacy."id" FROM cache_old_account legacy JOIN cache_owner_map owner ON owner.table_name='account' AND owner.key=legacy."id"::text;
ALTER TABLE public."account" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."account" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."client" DROP CONSTRAINT "client_pkey";
ALTER TABLE public."client" ADD COLUMN trader_id TEXT;
DELETE FROM public."client";
INSERT INTO public."client" (trader_id,"id") SELECT owner.trader_id,legacy."id" FROM cache_old_client legacy JOIN cache_owner_map owner ON owner.table_name='client' AND owner.key=legacy."id"::text;
ALTER TABLE public."client" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."client" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."strategy" DROP CONSTRAINT "strategy_pkey";
ALTER TABLE public."strategy" ADD COLUMN trader_id TEXT;
DELETE FROM public."strategy";
INSERT INTO public."strategy" (trader_id,"id","order_id_tag","oms_type","manage_contingent_orders","manage_gtd_expiry") SELECT owner.trader_id,legacy."id",legacy."order_id_tag",legacy."oms_type",legacy."manage_contingent_orders",legacy."manage_gtd_expiry" FROM cache_old_strategy legacy JOIN cache_owner_map owner ON owner.table_name='strategy' AND owner.key=legacy."id"::text;
ALTER TABLE public."strategy" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."strategy" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."currency" DROP CONSTRAINT "currency_pkey";
ALTER TABLE public."currency" ADD COLUMN trader_id TEXT;
DELETE FROM public."currency";
INSERT INTO public."currency" (trader_id,"id","precision","iso4217","name","currency_type") SELECT owner.trader_id,legacy."id",legacy."precision",legacy."iso4217",legacy."name",legacy."currency_type" FROM cache_old_currency legacy JOIN cache_owner_map owner ON owner.table_name='currency' AND owner.key=legacy."id"::text;
ALTER TABLE public."currency" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."currency" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."instrument" DROP CONSTRAINT "instrument_pkey";
ALTER TABLE public."instrument" ADD COLUMN trader_id TEXT;
DELETE FROM public."instrument";
INSERT INTO public."instrument" (trader_id,"id","kind","raw_symbol","asset_class","underlying","base_currency","quote_currency","settlement_currency","isin","exchange","strategy_type","option_kind","strike_price","activation_ns","expiration_ns","price_precision","size_precision","price_increment","size_increment","is_inverse","multiplier","lot_size","max_quantity","min_quantity","max_notional","min_notional","max_price","min_price","margin_init","margin_maint","maker_fee","taker_fee","ts_event","ts_init","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."kind",legacy."raw_symbol",legacy."asset_class",legacy."underlying",legacy."base_currency",legacy."quote_currency",legacy."settlement_currency",legacy."isin",legacy."exchange",legacy."strategy_type",legacy."option_kind",legacy."strike_price",legacy."activation_ns",legacy."expiration_ns",legacy."price_precision",legacy."size_precision",legacy."price_increment",legacy."size_increment",legacy."is_inverse",legacy."multiplier",legacy."lot_size",legacy."max_quantity",legacy."min_quantity",legacy."max_notional",legacy."min_notional",legacy."max_price",legacy."min_price",legacy."margin_init",legacy."margin_maint",legacy."maker_fee",legacy."taker_fee",legacy."ts_event",legacy."ts_init",legacy."created_at",legacy."updated_at" FROM cache_old_instrument legacy JOIN cache_owner_map owner ON owner.table_name='instrument' AND owner.key=legacy."id"::text;
ALTER TABLE public."instrument" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."instrument" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."order" DROP CONSTRAINT "order_pkey";
DELETE FROM public."order";
INSERT INTO public."order" (trader_id,"id","strategy_id","instrument_id","client_order_id","venue_order_id","position_id","account_id","last_trade_id","order_type","order_side","quantity","price","activation_price","trigger_price","trigger_type","limit_offset","trailing_offset","trailing_offset_type","time_in_force","expire_time","filled_qty","liquidity_side","avg_px","slippage","commissions","status","is_post_only","is_reduce_only","is_quote_quantity","display_qty","emulation_trigger","trigger_instrument_id","contingency_type","order_list_id","linked_order_ids","parent_order_id","exec_algorithm_id","exec_algorithm_params","exec_spawn_id","tags","init_id","ts_init","ts_last","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."strategy_id",legacy."instrument_id",legacy."client_order_id",legacy."venue_order_id",legacy."position_id",legacy."account_id",legacy."last_trade_id",legacy."order_type",legacy."order_side",legacy."quantity",legacy."price",legacy."activation_price",legacy."trigger_price",legacy."trigger_type",legacy."limit_offset",legacy."trailing_offset",legacy."trailing_offset_type",legacy."time_in_force",legacy."expire_time",legacy."filled_qty",legacy."liquidity_side",legacy."avg_px",legacy."slippage",legacy."commissions",legacy."status",legacy."is_post_only",legacy."is_reduce_only",legacy."is_quote_quantity",legacy."display_qty",legacy."emulation_trigger",legacy."trigger_instrument_id",legacy."contingency_type",legacy."order_list_id",legacy."linked_order_ids",legacy."parent_order_id",legacy."exec_algorithm_id",legacy."exec_algorithm_params",legacy."exec_spawn_id",legacy."tags",legacy."init_id",legacy."ts_init",legacy."ts_last",legacy."created_at",legacy."updated_at" FROM cache_old_order legacy JOIN cache_owner_map owner ON owner.table_name='order' AND owner.key=legacy."id"::text;
ALTER TABLE public."order" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."order" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."order_event" DROP CONSTRAINT "order_event_pkey";
DELETE FROM public."order_event";
INSERT INTO public."order_event" (trader_id,"id","kind","strategy_id","instrument_id","client_order_id","client_id","reason","trade_id","currency","order_type","order_side","quantity","time_in_force","liquidity_side","post_only","reduce_only","quote_quantity","reconciliation","price","last_px","last_qty","activation_price","trigger_price","trigger_type","limit_offset","trailing_offset","trailing_offset_type","expire_time","display_qty","emulation_trigger","trigger_instrument_id","contingency_type","order_list_id","linked_order_ids","parent_order_id","exec_algorithm_id","exec_algorithm_params","exec_spawn_id","venue_order_id","account_id","position_id","commission","tags","ts_event","ts_init","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."kind",legacy."strategy_id",legacy."instrument_id",legacy."client_order_id",legacy."client_id",legacy."reason",legacy."trade_id",legacy."currency",legacy."order_type",legacy."order_side",legacy."quantity",legacy."time_in_force",legacy."liquidity_side",legacy."post_only",legacy."reduce_only",legacy."quote_quantity",legacy."reconciliation",legacy."price",legacy."last_px",legacy."last_qty",legacy."activation_price",legacy."trigger_price",legacy."trigger_type",legacy."limit_offset",legacy."trailing_offset",legacy."trailing_offset_type",legacy."expire_time",legacy."display_qty",legacy."emulation_trigger",legacy."trigger_instrument_id",legacy."contingency_type",legacy."order_list_id",legacy."linked_order_ids",legacy."parent_order_id",legacy."exec_algorithm_id",legacy."exec_algorithm_params",legacy."exec_spawn_id",legacy."venue_order_id",legacy."account_id",legacy."position_id",legacy."commission",legacy."tags",legacy."ts_event",legacy."ts_init",legacy."created_at",legacy."updated_at" FROM cache_old_order_event legacy JOIN cache_owner_map owner ON owner.table_name='order_event' AND owner.key=legacy."id"::text;
ALTER TABLE public."order_event" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."order_event" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."order_position_index" DROP CONSTRAINT "order_position_index_pkey";
ALTER TABLE public."order_position_index" ADD COLUMN trader_id TEXT;
DELETE FROM public."order_position_index";
INSERT INTO public."order_position_index" (trader_id,"client_order_id","position_id","created_at","updated_at") SELECT owner.trader_id,legacy."client_order_id",legacy."position_id",legacy."created_at",legacy."updated_at" FROM cache_old_order_position_index legacy JOIN cache_owner_map owner ON owner.table_name='order_position_index' AND owner.key=legacy."client_order_id"::text;
ALTER TABLE public."order_position_index" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."order_position_index" ADD PRIMARY KEY (trader_id,"client_order_id");

ALTER TABLE public."position_event" DROP CONSTRAINT "position_event_pkey";
DELETE FROM public."position_event";
INSERT INTO public."position_event" (trader_id,"event_sequence","id","kind","strategy_id","instrument_id","client_order_id","venue_order_id","account_id","trade_id","currency","order_type","order_side","last_px","last_qty","liquidity_side","position_id","commission","ts_event","ts_init","created_at","updated_at") SELECT owner.trader_id,legacy."event_sequence",legacy."id",legacy."kind",legacy."strategy_id",legacy."instrument_id",legacy."client_order_id",legacy."venue_order_id",legacy."account_id",legacy."trade_id",legacy."currency",legacy."order_type",legacy."order_side",legacy."last_px",legacy."last_qty",legacy."liquidity_side",legacy."position_id",legacy."commission",legacy."ts_event",legacy."ts_init",legacy."created_at",legacy."updated_at" FROM cache_old_position_event legacy JOIN cache_owner_map owner ON owner.table_name='position_event' AND owner.key=legacy."event_sequence"::text;
ALTER TABLE public."position_event" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."position_event" ADD PRIMARY KEY (trader_id,"event_sequence");

ALTER TABLE public."position" DROP CONSTRAINT "position_pkey";
DELETE FROM public."position";
INSERT INTO public."position" (trader_id,"id","strategy_id","instrument_id","account_id","opening_order_id","closing_order_id","entry","side","signed_qty","quantity","peak_qty","quote_currency","base_currency","settlement_currency","avg_px_open","avg_px_close","realized_return","realized_pnl","unrealized_pnl","commissions","duration_ns","ts_opened","ts_closed","ts_init","ts_last","replay_state","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."strategy_id",legacy."instrument_id",legacy."account_id",legacy."opening_order_id",legacy."closing_order_id",legacy."entry",legacy."side",legacy."signed_qty",legacy."quantity",legacy."peak_qty",legacy."quote_currency",legacy."base_currency",legacy."settlement_currency",legacy."avg_px_open",legacy."avg_px_close",legacy."realized_return",legacy."realized_pnl",legacy."unrealized_pnl",legacy."commissions",legacy."duration_ns",legacy."ts_opened",legacy."ts_closed",legacy."ts_init",legacy."ts_last",legacy."replay_state",legacy."created_at",legacy."updated_at" FROM cache_old_position legacy JOIN cache_owner_map owner ON owner.table_name='position' AND owner.key=legacy."id"::text;
ALTER TABLE public."position" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."position" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."account_event" DROP CONSTRAINT "account_event_pkey";
ALTER TABLE public."account_event" ADD COLUMN trader_id TEXT;
DELETE FROM public."account_event";
INSERT INTO public."account_event" (trader_id,"id","kind","account_id","base_currency","balances","margins","is_reported","ts_event","ts_init","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."kind",legacy."account_id",legacy."base_currency",legacy."balances",legacy."margins",legacy."is_reported",legacy."ts_event",legacy."ts_init",legacy."created_at",legacy."updated_at" FROM cache_old_account_event legacy JOIN cache_owner_map owner ON owner.table_name='account_event' AND owner.key=legacy."id"::text;
ALTER TABLE public."account_event" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."account_event" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."trade" DROP CONSTRAINT "trade_pkey";
ALTER TABLE public."trade" ADD COLUMN trader_id TEXT;
DELETE FROM public."trade";
INSERT INTO public."trade" (trader_id,"id","instrument_id","price","quantity","aggressor_side","venue_trade_id","ts_event","ts_init","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."instrument_id",legacy."price",legacy."quantity",legacy."aggressor_side",legacy."venue_trade_id",legacy."ts_event",legacy."ts_init",legacy."created_at",legacy."updated_at" FROM cache_old_trade legacy JOIN cache_owner_map owner ON owner.table_name='trade' AND owner.key=legacy."id"::text;
ALTER TABLE public."trade" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."trade" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."quote" DROP CONSTRAINT "quote_pkey";
ALTER TABLE public."quote" ADD COLUMN trader_id TEXT;
DELETE FROM public."quote";
INSERT INTO public."quote" (trader_id,"id","instrument_id","bid_price","ask_price","bid_size","ask_size","ts_event","ts_init","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."instrument_id",legacy."bid_price",legacy."ask_price",legacy."bid_size",legacy."ask_size",legacy."ts_event",legacy."ts_init",legacy."created_at",legacy."updated_at" FROM cache_old_quote legacy JOIN cache_owner_map owner ON owner.table_name='quote' AND owner.key=legacy."id"::text;
ALTER TABLE public."quote" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."quote" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."bar" DROP CONSTRAINT "bar_pkey";
ALTER TABLE public."bar" ADD COLUMN trader_id TEXT;
DELETE FROM public."bar";
INSERT INTO public."bar" (trader_id,"id","instrument_id","step","bar_aggregation","price_type","aggregation_source","open","high","low","close","volume","ts_event","ts_init","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."instrument_id",legacy."step",legacy."bar_aggregation",legacy."price_type",legacy."aggregation_source",legacy."open",legacy."high",legacy."low",legacy."close",legacy."volume",legacy."ts_event",legacy."ts_init",legacy."created_at",legacy."updated_at" FROM cache_old_bar legacy JOIN cache_owner_map owner ON owner.table_name='bar' AND owner.key=legacy."id"::text;
ALTER TABLE public."bar" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."bar" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."signal" DROP CONSTRAINT "signal_pkey";
ALTER TABLE public."signal" ADD COLUMN trader_id TEXT;
DELETE FROM public."signal";
INSERT INTO public."signal" (trader_id,"id","name","value","ts_event","ts_init","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."name",legacy."value",legacy."ts_event",legacy."ts_init",legacy."created_at",legacy."updated_at" FROM cache_old_signal legacy JOIN cache_owner_map owner ON owner.table_name='signal' AND owner.key=legacy."id"::text;
ALTER TABLE public."signal" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."signal" ADD PRIMARY KEY (trader_id,"id");

ALTER TABLE public."custom" DROP CONSTRAINT "custom_pkey";
ALTER TABLE public."custom" ADD COLUMN trader_id TEXT;
DELETE FROM public."custom";
INSERT INTO public."custom" (trader_id,"id","data_type","metadata","identifier","value","ts_event","ts_init","created_at","updated_at") SELECT owner.trader_id,legacy."id",legacy."data_type",legacy."metadata",legacy."identifier",legacy."value",legacy."ts_event",legacy."ts_init",legacy."created_at",legacy."updated_at" FROM cache_old_custom legacy JOIN cache_owner_map owner ON owner.table_name='custom' AND owner.key=legacy."id"::text;
ALTER TABLE public."custom" ALTER COLUMN trader_id SET NOT NULL;
ALTER TABLE public."custom" ADD PRIMARY KEY (trader_id,"id");

INSERT INTO public.trader(id) SELECT DISTINCT trader_id FROM cache_owner_map ON CONFLICT (id) DO NOTHING;

ALTER TABLE public."account" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."client" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."strategy" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."currency" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."instrument" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."order" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."order_event" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."order_position_index" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."position_event" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."position" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."account_event" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."trade" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."quote" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."bar" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."signal" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."custom" ADD FOREIGN KEY (trader_id) REFERENCES public.trader(id) ON DELETE CASCADE;
ALTER TABLE public."instrument" ADD FOREIGN KEY (trader_id,"base_currency") REFERENCES public."currency"(trader_id,id);
ALTER TABLE public."instrument" ADD FOREIGN KEY (trader_id,"quote_currency") REFERENCES public."currency"(trader_id,id);
ALTER TABLE public."instrument" ADD FOREIGN KEY (trader_id,"settlement_currency") REFERENCES public."currency"(trader_id,id);
ALTER TABLE public."order" ADD FOREIGN KEY (trader_id,"instrument_id") REFERENCES public."instrument"(trader_id,id) ON DELETE CASCADE;
ALTER TABLE public."order_event" ADD FOREIGN KEY (trader_id,"instrument_id") REFERENCES public."instrument"(trader_id,id) ON DELETE CASCADE;
ALTER TABLE public."order_event" ADD FOREIGN KEY (trader_id,"client_id") REFERENCES public."client"(trader_id,id) ON DELETE CASCADE;
ALTER TABLE public."order_event" ADD FOREIGN KEY (trader_id,"currency") REFERENCES public."currency"(trader_id,id);
ALTER TABLE public."position_event" ADD FOREIGN KEY (trader_id,"instrument_id") REFERENCES public."instrument"(trader_id,id) ON DELETE CASCADE;
ALTER TABLE public."position_event" ADD FOREIGN KEY (trader_id,"currency") REFERENCES public."currency"(trader_id,id);
ALTER TABLE public."position" ADD FOREIGN KEY (trader_id,"instrument_id") REFERENCES public."instrument"(trader_id,id) ON DELETE CASCADE;
ALTER TABLE public."account_event" ADD FOREIGN KEY (trader_id,"account_id") REFERENCES public."account"(trader_id,id) ON DELETE CASCADE;
ALTER TABLE public."account_event" ADD FOREIGN KEY (trader_id,"base_currency") REFERENCES public."currency"(trader_id,id);
ALTER TABLE public."trade" ADD FOREIGN KEY (trader_id,"instrument_id") REFERENCES public."instrument"(trader_id,id) ON DELETE CASCADE;
ALTER TABLE public."quote" ADD FOREIGN KEY (trader_id,"instrument_id") REFERENCES public."instrument"(trader_id,id) ON DELETE CASCADE;
ALTER TABLE public."bar" ADD FOREIGN KEY (trader_id,"instrument_id") REFERENCES public."instrument"(trader_id,id) ON DELETE CASCADE;
DROP INDEX public.idx_position_event_position_id;
CREATE INDEX idx_position_event_position_id ON public.position_event(trader_id,position_id,event_sequence);
