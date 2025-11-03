CREATE TABLE IF NOT EXISTS order_metrics_snapshot (
  id BIGSERIAL PRIMARY KEY,
  window_start TIMESTAMPTZ,
  window_end TIMESTAMPTZ,
  region TEXT,
  total_orders BIGINT,
  total_revenue NUMERIC(18,2),
  avg_order_value NUMERIC(12,2),
  generated_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ DEFAULT now(),
  UNIQUE(window_start, window_end, region)
);
