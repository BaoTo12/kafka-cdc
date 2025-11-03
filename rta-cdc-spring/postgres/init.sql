-- This file is executed by docker-entrypoint-initdb.d when Postgres container starts
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- create source tables in ordersdb
CREATE TABLE IF NOT EXISTS users (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name TEXT,
  region TEXT,
  created_at TIMESTAMPTZ DEFAULT now(),
  updated_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS orders (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id UUID REFERENCES users(id),
  amount NUMERIC(12,2),
  currency TEXT DEFAULT 'USD',
  status TEXT CHECK (status IN ('CREATED','PAID','CANCELLED','REFUNDED')),
  created_at TIMESTAMPTZ DEFAULT now(),
  updated_at TIMESTAMPTZ DEFAULT now()
);

-- create analytics database and user for sink
CREATE DATABASE analytics;
\connect analytics
CREATE USER analytics WITH PASSWORD 'analytics_pwd';
GRANT ALL PRIVILEGES ON DATABASE analytics TO analytics;
\connect ordersdb
