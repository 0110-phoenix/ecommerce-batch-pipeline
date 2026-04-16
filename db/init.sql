CREATE TABLE IF NOT EXISTS customer_segments (
    user_id BIGINT PRIMARY KEY,
    total_purchases INTEGER NOT NULL,
    total_spent DOUBLE PRECISION NOT NULL,
    avg_order_value DOUBLE PRECISION,
    first_purchase TIMESTAMP,
    last_purchase TIMESTAMP,
    days_since_last_purchase INTEGER,
    unique_products INTEGER,
    unique_categories INTEGER,
    unique_brands INTEGER,
    rfm_segment VARCHAR(20),
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS product_analytics (
    product_id BIGINT PRIMARY KEY,
    category VARCHAR(255),
    brand VARCHAR(255),
    avg_price DOUBLE PRECISION,
    total_views INTEGER DEFAULT 0,
    total_cart_adds INTEGER DEFAULT 0,
    total_purchases INTEGER DEFAULT 0,
    conversion_rate DOUBLE PRECISION,
    revenue DOUBLE PRECISION DEFAULT 0,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ml_features (
    user_id BIGINT PRIMARY KEY,
    recency INTEGER,
    frequency INTEGER,
    monetary DOUBLE PRECISION,
    avg_basket_size DOUBLE PRECISION,
    purchase_frequency_days DOUBLE PRECISION,
    preferred_category VARCHAR(255),
    preferred_brand VARCHAR(255),
    price_sensitivity VARCHAR(20),
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_segments_rfm ON customer_segments(rfm_segment);
CREATE INDEX IF NOT EXISTS idx_products_category ON product_analytics(category);
CREATE INDEX IF NOT EXISTS idx_features_user ON ml_features(user_id);
