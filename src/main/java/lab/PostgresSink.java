package lab;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collections;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import lab.StarRow.Table;

/** В одной транзакции сначала записываем измерения, затем все связанные факты. */
public final class PostgresSink extends RichSinkFunction<StarRow> implements CheckpointedFunction {
    private transient Connection db;
    private transient PreparedStatement[] statements;
    private transient int pending;

    @Override
    public void open(OpenContext context) throws SQLException {
        db = DriverManager.getConnection(
                "jdbc:postgresql://postgres:5432/lab?stringtype=unspecified&reWriteBatchedInserts=true",
                "lab", "lab");
        db.setAutoCommit(false);
        statements = new PreparedStatement[Table.values().length];
        for (Table t : Table.values()) {
            String placeholders = String.join(",", Collections.nCopies(t.columns.length, "?"));
            String conflict = t == Table.FACT
                    ? "ON CONFLICT (source_file,id) DO UPDATE SET kafka_topic=excluded.kafka_topic,"
                    + " kafka_partition=excluded.kafka_partition,kafka_offset=excluded.kafka_offset"
                    + " WHERE fact_sales.kafka_offset < excluded.kafka_offset"
                    : "ON CONFLICT (" + t.columns[0] + ") DO NOTHING";
            String sql = "INSERT INTO star." + t.table + " (" + String.join(",", t.columns)
                    + ") VALUES (" + placeholders + ") " + conflict;
            statements[t.ordinal()] = db.prepareStatement(sql);
        }
    }

    @Override
    public void invoke(StarRow event, Context context) throws SQLException {
        for (int i = 0; i < statements.length; i++) {
            var stmt = statements[i];
            String[] row = event.rows[i];
            for (int j = 0; j < row.length; j++) stmt.setString(j + 1, row[j]);
            stmt.addBatch();
        }
        if (++pending >= 200) flush();
    }

    private void flush() throws SQLException {
        if (pending == 0) return;
        try {
            for (var stmt : statements) stmt.executeBatch();
            db.commit();
            pending = 0;
        } catch (SQLException failure) {
            db.rollback();
            throw failure;
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws SQLException {
        // До подтверждения checkpoint должны сохраниться и неполные пакеты.
        flush();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {}

    @Override
    public void close() throws SQLException {
        if (db != null) db.close();
    }
}
