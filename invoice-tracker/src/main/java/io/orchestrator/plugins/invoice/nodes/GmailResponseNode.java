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
 * Sends email response back to inquirer with payment status.
 *
 * Subscribes to: payment.status_retrieved
 * Publishes: email.sent
 */
public class GmailResponseNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(GmailResponseNode.class);

    @Override
    public String getType() {
        return "gmail-response";
    }

    @Override
    protected String getEventSubject() {
        return "payment.status_retrieved";
    }

    @Override
    protected String getSuccessEventSubject() {
        return "email.sent";
    }

    @Override
    protected String getFailureEventSubject() {
        return "email.send.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        String workflowId = (String) task.getPayload().get("workflow_id");
        log.info("Composing response for workflow: {}", workflowId);

        // Read original email
        Optional<String> emailData = context.getKeyValueStore().get("workflows/" + workflowId + "/email");
        if (emailData.isEmpty()) {
            return TaskResult.failure("Original email not found");
        }

        // Read payment status
        Optional<String> paymentData = context.getKeyValueStore().get("workflows/" + workflowId + "/payment_status");
        if (paymentData.isEmpty()) {
            return TaskResult.failure("Payment status not found");
        }

        log.info("Email data: {}", emailData.get());
        log.info("Payment data: {}", paymentData.get());

        // TODO: Use LangChain4j to generate response
        // String responseBody = generateResponse(paymentData.get());

        // TODO: Send email via Gmail API
        // gmailService.sendReply(originalEmail, responseBody);

        // MOCK: Simulate sending email
        String response = simulateSendingEmail(paymentData.get());
        log.info("MOCK: Email response sent - {}", response);

        // Store confirmation
        context.getKeyValueStore().put("workflows/" + workflowId + "/response_sent",
            "{\"sent_at\": \"" + java.time.Instant.now() + "\"}");

        // Publish email.sent
        Event event = Event.builder()
            .subject("email.sent")
            .putPayload("workflow_id", workflowId)
            .build();
        context.getEventBus().publish(event);

        return TaskResult.success("Email response sent");
    }

    private String simulateSendingEmail(String paymentStatus) {
        // MOCK: Generate response based on payment status
        if (paymentStatus.contains("scheduled")) {
            return "Your payment is scheduled for 2024-02-15. Thank you for your inquiry.";
        } else if (paymentStatus.contains("paid")) {
            return "Your invoice has been paid. Thank you!";
        } else {
            return "We're looking into your inquiry and will respond shortly.";
        }
    }

    @Override
    public Duration getHeartbeatInterval() {
        return Duration.ofSeconds(10);
    }
}
