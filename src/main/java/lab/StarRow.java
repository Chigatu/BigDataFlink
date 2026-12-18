package lab;

import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/** Восемь строк звезды для одного входного события. */
public class StarRow {
    public String[][] rows;
    public StarRow() {}

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final DateTimeFormatter DATE = DateTimeFormatter.ofPattern("M/d/uuuu")
            .withResolverStyle(java.time.format.ResolverStyle.STRICT);

    // Для каждого измерения задаём ключ, затем атрибуты в порядке записи.
    enum Table {
        CUSTOMER("dim_customer", 1, "customer_key customer_email customer_first_name customer_last_name "
                + "customer_age customer_country customer_postal_code customer_pet_type customer_pet_name customer_pet_breed"),
        SELLER("dim_seller", 1, "seller_key seller_email seller_first_name seller_last_name seller_country seller_postal_code"),
        STORE("dim_store", 1, "store_key store_email store_name store_location store_city store_state store_country store_phone"),
        SUPPLIER("dim_supplier", 1, "supplier_key supplier_email supplier_name supplier_contact supplier_phone "
                + "supplier_address supplier_city supplier_country"),
        PRODUCT("dim_product", 3, "product_key product_name product_brand product_category"),
        SPEC("dim_spec", 8, "spec_key pet_category product_weight product_color product_size product_material "
                + "product_description product_release_date product_expiry_date"),
        DAY("dim_date", 0, "sale_date sale_year sale_quarter sale_month iso_weekday"),
        FACT("fact_sales", 0, "source_file id sale_customer_id sale_seller_id sale_product_id "
                + "customer_key seller_key store_key supplier_key product_key spec_key sale_date "
                + "sale_quantity sale_total_price product_price product_quantity product_rating product_reviews "
                + "kafka_topic kafka_partition kafka_offset");

        final String table;
        final int naturalKeySize;
        final String[] columns;

        Table(String table, int naturalKeySize, String columns) {
            this.table = table;
            this.naturalKeySize = naturalKeySize;
            this.columns = columns.split(" ");
        }
    }

    public static StarRow transform(Tuple5<String,String,String,Integer,Long> message) throws Exception {
        var node = JSON.readTree(message.f1);
        Map<String,String> values = new HashMap<>();
        node.fields().forEachRemaining(e -> values.put(e.getKey(), e.getValue().asText()));
        if (values.size() != 51 || !message.f0.equals(values.get("source_file") + ":" + values.get("id"))) {
            throw new IllegalArgumentException("Invalid Kafka event at offset " + message.f4);
        }
        for (String col : List.of("customer_postal_code", "seller_postal_code", "store_state")) {
            if (values.get(col).isEmpty()) values.put(col, null);
        }
        for (String col : List.of("sale_date", "product_release_date", "product_expiry_date")) {
            values.put(col, LocalDate.parse(values.get(col), DATE).toString());
        }
        LocalDate day = LocalDate.parse(values.get("sale_date"));
        values.put("sale_year", String.valueOf(day.getYear()));
        values.put("sale_month", String.valueOf(day.getMonthValue()));
        values.put("sale_quarter", String.valueOf(1 + (day.getMonthValue() - 1) / 3));
        values.put("iso_weekday", String.valueOf(day.getDayOfWeek().getValue()));
        values.put("kafka_topic", message.f2);
        values.put("kafka_partition", message.f3.toString());
        values.put("kafka_offset", message.f4.toString());

        var out = new StarRow();
        out.rows = new String[Table.values().length][];
        var digest = MessageDigest.getInstance("SHA-256");
        for (Table t : Table.values()) {
            if (t.naturalKeySize > 0) {
                // Массив JSON однозначно задаёт границы полей и не зависит от порядка событий.
                String[] parts = Arrays.stream(t.columns, 1, 1 + t.naturalKeySize)
                        .map(values::get).toArray(String[]::new);
                byte[] key = digest.digest(JSON.writeValueAsBytes(parts));
                values.put(t.columns[0], HexFormat.of().formatHex(key));
            }
            out.rows[t.ordinal()] = Arrays.stream(t.columns).map(col -> {
                if (!values.containsKey(col)) throw new IllegalArgumentException("Missing " + col);
                return values.get(col);
            }).toArray(String[]::new);
        }
        return out;
    }
}
