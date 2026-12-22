package com.lyapunov.sample;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lyapunov.config.Env;
import com.lyapunov.schema.SchemaBootstrap;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ScopeType;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.Callable;

/**
 * Reproducible example of integrating an application with LYAPUNOV's outbox.
 *
 * <p>The example writes its own business row ({@code sample_orders}) and the
 * outbox row in the same PostgreSQL transaction. It uses the shared local
 * LYAPUNOV database from Docker Compose for brevity; see
 * {@code docs/INTEGRATING_YOUR_APPLICATION.md} for the integration boundary.
 */
@Command(
    name = "lyapunov-sample-order",
    mixinStandardHelpOptions = true,
    description = "Example application writing business data and an outbox row in one PostgreSQL transaction.",
    subcommands = {
        SampleOrderCli.InitCommand.class,
        SampleOrderCli.CreateCommand.class,
        SampleOrderCli.DemoAtomicityCommand.class,
        SampleOrderCli.ListCommand.class
    }
)
public final class SampleOrderCli implements Runnable {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Option(
        names = "--jdbc-url",
        scope = ScopeType.INHERIT,
        description = "PostgreSQL JDBC URL (default: ${DEFAULT-VALUE})."
    )
    private String jdbcUrl = defaultJdbcUrl();

    @Option(
        names = "--db-user",
        scope = ScopeType.INHERIT,
        description = "PostgreSQL user (default: ${DEFAULT-VALUE})."
    )
    private String dbUser = Env.get("LYAPUNOV_DB_USER", "lyapunov");

    @Option(
        names = "--db-password",
        scope = ScopeType.INHERIT,
        description = "PostgreSQL password (default: ${DEFAULT-VALUE})."
    )
    private String dbPassword = Env.get("LYAPUNOV_DB_PASSWORD", "password");

    public static void main(String[] args) {
        int exitCode = new CommandLine(new SampleOrderCli()).execute(args);
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    @Override
    public void run() {
        CommandLine.usage(this, System.out);
    }

    private static String defaultJdbcUrl() {
        String canonical = System.getenv("LYAPUNOV_JDBC_URL");
        if (canonical != null && !canonical.isBlank()) {
            return canonical;
        }
        return Env.get(
            "LYAPUNOV_DB_URL", "jdbc:postgresql://localhost:5432/lyapunov"
        );
    }

    private HikariDataSource dataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(dbUser);
        config.setPassword(dbPassword);
        config.setMaximumPoolSize(4);
        config.setPoolName("lyapunov-sample-order-pool");
        config.setConnectionTimeout(5000);
        return new HikariDataSource(config);
    }

    private static SampleOrderStore initialize(DataSource dataSource) throws SQLException {
        SchemaBootstrap.apply(dataSource);
        SampleOrderStore store = new SampleOrderStore(dataSource);
        store.initializeSchema();
        return store;
    }

    @Command(name = "init", description = "Apply the LYAPUNOV schema and create the sample_orders table.")
    static final class InitCommand implements Callable<Integer> {

        @CommandLine.ParentCommand
        private SampleOrderCli parent;

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource dataSource = parent.dataSource()) {
                initialize(dataSource);
                ObjectNode response = JSON.createObjectNode();
                response.put("status", "READY");
                response.put("sampleTable", SampleOrderStore.TABLE);
                System.out.println(JSON.writerWithDefaultPrettyPrinter().writeValueAsString(response));
            }
            return 0;
        }
    }

    @Command(name = "create", description = "Create an order and its outbox event in one transaction.")
    static final class CreateCommand implements Callable<Integer> {

        @CommandLine.ParentCommand
        private SampleOrderCli parent;

        @Parameters(index = "0", description = "Business order identifier.")
        private String orderId;

        @Parameters(index = "1", description = "Positive order amount in cents.")
        private long amountCents;

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource dataSource = parent.dataSource()) {
                SampleOrderStore store = initialize(dataSource);
                SampleOrderStore.Result result = store.createOrder(orderId, amountCents);
                ObjectNode response = JSON.createObjectNode();
                response.put("orderId", result.orderId());
                response.put("amountCents", result.amountCents());
                response.put("eventId", result.eventId().toString());
                response.put("sequenceNumber", result.sequenceNumber());
                response.put("outboxStatus", result.outboxStatus().name());
                response.put("sharedTransaction", true);
                System.out.println(JSON.writerWithDefaultPrettyPrinter().writeValueAsString(response));
            }
            return 0;
        }
    }

    @Command(
        name = "demo-atomicity",
        description = "Demonstrate a committed order/event pair and a rolled-back failure in one run."
    )
    static final class DemoAtomicityCommand implements Callable<Integer> {

        @CommandLine.ParentCommand
        private SampleOrderCli parent;

        @Override
        public Integer call() throws Exception {
            String suffix = UUID.randomUUID().toString().substring(0, 8);
            String committedId = "demo-committed-" + suffix;
            String rolledBackId = "demo-rolled-back-" + suffix;

            try (HikariDataSource dataSource = parent.dataSource()) {
                SampleOrderStore store = initialize(dataSource);

                SampleOrderStore.Result committed =
                    store.createOrder(committedId, 1250);

                String rollbackError = null;
                try {
                    store.createOrder(rolledBackId, 9900, true);
                } catch (IllegalStateException expected) {
                    rollbackError = expected.getMessage();
                }

                boolean committedOrderPersisted = store.orderExists(committedId);
                boolean committedOutboxPersisted = store.outboxExists(committedId);
                boolean rolledBackOrderPersisted = store.orderExists(rolledBackId);
                boolean rolledBackOutboxPersisted = store.outboxExists(rolledBackId);

                boolean pass = committedOrderPersisted
                    && committedOutboxPersisted
                    && !rolledBackOrderPersisted
                    && !rolledBackOutboxPersisted
                    && rollbackError != null;

                ObjectNode response = JSON.createObjectNode();
                response.put("verdict", pass ? "PASS" : "FAIL");
                response.put("committedOrderId", committedId);
                response.put("committedEventId", committed.eventId().toString());
                response.put("committedSequenceNumber", committed.sequenceNumber());
                response.put("committedOrderPersisted", committedOrderPersisted);
                response.put("committedOutboxPersisted", committedOutboxPersisted);
                response.put("rolledBackOrderId", rolledBackId);
                response.put("rolledBackOrderPersisted", rolledBackOrderPersisted);
                response.put("rolledBackOutboxPersisted", rolledBackOutboxPersisted);
                if (rollbackError != null) {
                    response.put("rollbackReason", rollbackError);
                }
                System.out.println(JSON.writerWithDefaultPrettyPrinter().writeValueAsString(response));

                return pass ? 0 : 1;
            }
        }
    }

    @Command(name = "list", description = "List rows in the example business table.")
    static final class ListCommand implements Callable<Integer> {

        @CommandLine.ParentCommand
        private SampleOrderCli parent;

        @Override
        public Integer call() throws Exception {
            try (HikariDataSource dataSource = parent.dataSource()) {
                SampleOrderStore store = initialize(dataSource);
                ArrayNode orders = JSON.createArrayNode();
                for (SampleOrderStore.Order order : store.listOrders()) {
                    ObjectNode node = orders.addObject();
                    node.put("orderId", order.orderId());
                    node.put("amountCents", order.amountCents());
                    node.put("createdAt", order.createdAt().toString());
                }
                ObjectNode response = JSON.createObjectNode();
                response.put("count", orders.size());
                response.set("orders", orders);
                System.out.println(JSON.writerWithDefaultPrettyPrinter().writeValueAsString(response));
            }
            return 0;
        }
    }
}
