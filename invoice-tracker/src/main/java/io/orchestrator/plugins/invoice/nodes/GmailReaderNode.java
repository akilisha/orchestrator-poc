package io.orchestrator.plugins.invoice.nodes;

import io.orchestrator.event.Event;
import io.orchestrator.node.AbstractNode;
import io.orchestrator.node.NodeContext;
import io.orchestrator.task.Task;
import io.orchestrator.task.TaskResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;

/**
 * Reads emails from Gmail using OAuth, maintains cursor, and triggers workflow.
 *
 * Responsibilities:
 * - Poll Gmail for new emails (or read specific email ID)
 * - Maintain cursor (last read email ID) in KV store
 * - Download email content and attachments to temp storage
 * - Publish email.received event for each new email
 *
 * KV Keys:
 * - gmail/cursor: String (last read email ID)
 * - workflows/{id}/email: {id, from, to, subject, body, timestamp, has_attachments}
 * - workflows/{id}/attachments: ["/tmp/{workflow_id}/attachment1.pdf", ...]
 *
 * Events:
 * - Subscribes: gmail.poll.scheduled
 * - Publishes: email.received
 */
public class GmailReaderNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(GmailReaderNode.class);
    private static final String CURSOR_KEY = "gmail/cursor";

    @Override
    public String getType() {
        return "gmail-reader";
    }

    @Override
    public void initialize(NodeContext context) {
        super.initialize(context);

        // TODO: Initialize Gmail OAuth credentials from config
        // String clientId = context.getConfig().getConfig("oauth_client_id");
        // String clientSecret = context.getConfig().getConfig("oauth_client_secret");
        // String refreshToken = context.getConfig().getConfig("oauth_refresh_token");

        log.info("GmailReaderNode initialized - ready to poll Gmail");
    }

    @Override
    protected String getEventSubject() {
        return "gmail.poll.scheduled";
    }

    @Override
    protected String getSuccessEventSubject() {
        return "email.received";
    }

    @Override
    protected String getFailureEventSubject() {
        return "gmail.poll.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        log.info("Polling Gmail for new emails...");

        // 1. Get cursor from KV (last read email ID)
        Optional<String> cursor = context.getKeyValueStore().get(CURSOR_KEY);
        log.info("Current cursor: {}", cursor.orElse("START"));

        // 2. TODO: Connect to Gmail API
        // GmailService gmail = new GmailService(credentials);
        // List<Email> newEmails = gmail.listEmailsSince(cursor.orElse(null), 10);

        // 3. MOCK: Simulate finding emails
        int emailCount = simulateFindingEmails(cursor.orElse("START"));

        if (emailCount == 0) {
            log.info("No new emails found");
            return TaskResult.success("No new emails");
        }

        log.info("Found {} new email(s)", emailCount);
        return TaskResult.success("Processed " + emailCount + " emails");
    }

    /**
     * Mock implementation - simulates finding emails and triggering workflow.
     * TODO: Replace with real Gmail API integration
     */
    private int simulateFindingEmails(String currentCursor) throws Exception {
        // MOCK: Simulate finding 1 email
        String emailId = "email-" + System.currentTimeMillis();
        String workflowId = "invoice-workflow-" + emailId;

        log.info("MOCK: Simulating email found - {}", emailId);

        // Store email content in KV
        String emailContent = String.format("""
            {
                "id": "%s",
                "from": "vendor@example.com",
                "to": "accounts@mycompany.com",
                "subject": "Invoice #INV-12345 Payment Inquiry",
                "body": "Hi, can you confirm when invoice INV-12345 will be paid?",
                "timestamp": "%s",
                "has_attachments": false
            }
            """, emailId, java.time.Instant.now());

        context.getKeyValueStore().put("workflows/" + workflowId + "/email", emailContent);
        log.info("Stored email content in KV: workflows/{}/email", workflowId);

        // Update cursor
        context.getKeyValueStore().put(CURSOR_KEY, emailId);
        log.info("Updated cursor to: {}", emailId);

        // Publish email.received event
        Event emailReceived = Event.builder()
            .subject("email.received")
            .putPayload("workflow_id", workflowId)
            .putPayload("email_id", emailId)
            .putPayload("from", "vendor@example.com")
            .putPayload("subject", "Invoice #INV-12345 Payment Inquiry")
            .putPayload("has_attachments", false)
            .build();

        context.getEventBus().publish(emailReceived);
        log.info("Published email.received event for workflow {}", workflowId);

        return 1; // Simulated 1 email
    }

    @Override
    public Duration getHeartbeatInterval() {
        return Duration.ofSeconds(10);
    }
}
