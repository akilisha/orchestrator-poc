package io.orchestrator.plugins.invoice.nodes;

import io.orchestrator.event.Event;
import io.orchestrator.node.AbstractNode;
import io.orchestrator.task.Task;
import io.orchestrator.task.TaskResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;

/**
 * Queries payment API to retrieve payment status for invoice.
 *
 * Subscribes to:
 * - invoice.inquiry.no_attachment
 * - attachment.not_invoice
 * - attachment.invoice_extracted
 *
 * Publishes: payment.status_retrieved
 */
public class PaymentDetailsNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(PaymentDetailsNode.class);

    @Override
    public String getType() {
        return "payment-details";
    }

    @Override
    protected String getEventSubject() {
        return "invoice.inquiry.*"; // Wildcard - listens to all invoice.inquiry events
    }

    @Override
    protected String getSuccessEventSubject() {
        return "payment.status_retrieved";
    }

    @Override
    protected String getFailureEventSubject() {
        return "payment.lookup.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        String workflowId = (String) task.getPayload().get("workflow_id");
        log.info("Looking up payment details for workflow: {}", workflowId);

        // TODO: Read invoice data from KV (if available)
        // Optional<String> invoiceData = context.getKeyValueStore().get("workflows/" + workflowId + "/invoice");

        // TODO: Query payment API
        // PaymentStatus status = paymentApiClient.getPaymentStatus(invoiceNumber);

        // MOCK: Simulate payment lookup
        String paymentStatus = simulatePaymentLookup(workflowId);

        // Store status in KV
        context.getKeyValueStore().put("workflows/" + workflowId + "/payment_status", paymentStatus);

        // Publish event
        Event event = Event.builder()
            .subject("payment.status_retrieved")
            .putPayload("workflow_id", workflowId)
            .putPayload("status", paymentStatus)
            .build();
        context.getEventBus().publish(event);

        return TaskResult.success("Payment status retrieved: " + paymentStatus);
    }

    private String simulatePaymentLookup(String workflowId) {
        log.info("MOCK: Simulating payment API lookup");
        return "{\"status\": \"scheduled\", \"payment_date\": \"2024-02-15\"}";
    }

    @Override
    public Duration getHeartbeatInterval() {
        return Duration.ofSeconds(10);
    }
}
