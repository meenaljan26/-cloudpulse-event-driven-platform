CREATE TABLE inventory (
  id SERIAL PRIMARY KEY,
  product VARCHAR(100) NOT NULL UNIQUE,
  stock INTEGER NOT NULL CHECK (stock >= 0)
);
CREATE TABLE orders (
  id SERIAL PRIMARY KEY,
  product VARCHAR(100) NOT NULL,
  quantity INTEGER NOT NULL,
  status VARCHAR(50) NOT NULL,
  created_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE processed_orders (
  order_id INTEGER PRIMARY KEY,
  processed_at TIMESTAMPTZ DEFAULT now()
);
INSERT INTO inventory (product, stock) VALUES
  ('Laptop', 5), ('Mouse', 17), ('Monitor', 5), ('Keyboard', 15);
