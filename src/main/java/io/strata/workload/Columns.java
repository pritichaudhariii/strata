package io.strata.workload;

import java.util.List;

/** Column names of the orders table every format stores. */
public final class Columns {
    public static final String KEY = "order_id";
    public static final String CUSTOMER = "customer_id";
    public static final String REGION = "region";
    public static final String STATUS = "status";
    public static final String AMOUNT = "amount";
    public static final String VERSION = "updated_batch";
    public static final String NOTE = "note";
    /** Present only in incoming batches: "U" for upsert, "D" for delete. */
    public static final String OP = "op";

    /** The columns of the table, in order. */
    public static final List<String> TABLE = List.of(KEY, CUSTOMER, REGION, STATUS, AMOUNT, VERSION, NOTE);

    private Columns() {}
}
