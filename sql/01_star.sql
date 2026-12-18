CREATE SCHEMA star;
CREATE TABLE star.dim_customer (
    customer_key text PRIMARY KEY,
    customer_email text UNIQUE NOT NULL,
    customer_first_name text NOT NULL, customer_last_name text NOT NULL,
    customer_age integer NOT NULL, customer_country text NOT NULL,
    customer_postal_code text, customer_pet_type text NOT NULL,
    customer_pet_name text NOT NULL, customer_pet_breed text NOT NULL
);
CREATE TABLE star.dim_seller (
    seller_key text PRIMARY KEY,
    seller_email text UNIQUE NOT NULL,
    seller_first_name text NOT NULL, seller_last_name text NOT NULL,
    seller_country text NOT NULL, seller_postal_code text
);
CREATE TABLE star.dim_store (
    store_key text PRIMARY KEY,
    store_email text UNIQUE NOT NULL, store_name text NOT NULL,
    store_location text NOT NULL, store_city text NOT NULL, store_state text,
    store_country text NOT NULL, store_phone text NOT NULL
);
CREATE TABLE star.dim_supplier (
    supplier_key text PRIMARY KEY,
    supplier_email text UNIQUE NOT NULL, supplier_name text NOT NULL,
    supplier_contact text NOT NULL, supplier_phone text NOT NULL,
    supplier_address text NOT NULL, supplier_city text NOT NULL, supplier_country text NOT NULL
);
CREATE TABLE star.dim_product (
    product_key text PRIMARY KEY,
    product_name text NOT NULL, product_brand text NOT NULL, product_category text NOT NULL,
    UNIQUE (product_name, product_brand, product_category)
);
-- Для одной товарной группы в источнике встречаются разные характеристики.
CREATE TABLE star.dim_spec (
    spec_key text PRIMARY KEY,
    pet_category text NOT NULL, product_weight numeric(8,2) NOT NULL,
    product_color text NOT NULL, product_size text NOT NULL,
    product_material text NOT NULL, product_description text NOT NULL,
    product_release_date date NOT NULL, product_expiry_date date NOT NULL,
    UNIQUE (pet_category, product_weight, product_color, product_size,
            product_material, product_description, product_release_date, product_expiry_date)
);
CREATE TABLE star.dim_date (
    sale_date date PRIMARY KEY, sale_year integer NOT NULL, sale_quarter integer NOT NULL,
    sale_month integer NOT NULL, iso_weekday integer NOT NULL
);
CREATE TABLE star.fact_sales (
    source_file text NOT NULL, id integer NOT NULL,
    PRIMARY KEY (source_file, id),
    kafka_topic text NOT NULL, kafka_partition integer NOT NULL,
    kafka_offset bigint NOT NULL, UNIQUE (kafka_topic, kafka_partition, kafka_offset),
    -- Эти номера локальны для CSV и сохраняются для трассировки.
    sale_customer_id integer NOT NULL, sale_seller_id integer NOT NULL, sale_product_id integer NOT NULL,
    customer_key text NOT NULL REFERENCES star.dim_customer,
    seller_key text NOT NULL REFERENCES star.dim_seller,
    store_key text NOT NULL REFERENCES star.dim_store,
    supplier_key text NOT NULL REFERENCES star.dim_supplier,
    product_key text NOT NULL REFERENCES star.dim_product,
    spec_key text NOT NULL REFERENCES star.dim_spec,
    sale_date date NOT NULL REFERENCES star.dim_date,
    sale_quantity integer NOT NULL CHECK (sale_quantity > 0),
    sale_total_price numeric(14,2) NOT NULL,
    product_price numeric(12,2) NOT NULL, product_quantity integer NOT NULL,
    product_rating numeric(3,1) NOT NULL, product_reviews integer NOT NULL
);

CREATE VIEW star.restored AS
SELECT *
FROM star.fact_sales
JOIN star.dim_customer USING (customer_key)
JOIN star.dim_seller USING (seller_key)
JOIN star.dim_store USING (store_key)
JOIN star.dim_supplier USING (supplier_key)
JOIN star.dim_product USING (product_key)
JOIN star.dim_spec USING (spec_key)
JOIN star.dim_date USING (sale_date);
