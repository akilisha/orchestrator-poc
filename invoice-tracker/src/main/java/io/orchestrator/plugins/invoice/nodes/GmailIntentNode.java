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
 * Analyzes email intent using LLM to determine if it's an invoice inquiry.
 *
 * Responsibilities:
 * - Read email content from KV
 * - Use LangChain4j + OpenAI to classify email intent
 * - Route based on intent and attachment presence
 *
 * KV Keys:
 * - Reads: workflows/{id}/email
 *
 * Events:
 * - Subscribes: email.received
 * - Publishes:
 *   - email.not_invoice (if not invoice inquiry)
 *   - invoice.inquiry.with_attachment (if invoice inquiry with attachments)
 *   - invoice.inquiry.no_attachment (if invoice inquiry without attachments)
 */
public class GmailIntentNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(GmailIntentNode.class);

    @Override
    public String getType() {
        return "gmail-intent";
    }

    @Override
    public void initialize(NodeContext context) {
        super.initialize(context);

        // TODO: Initialize LangChain4j + OpenAI
        // String apiKey = context.getConfig().getConfig("openai_api_key");
        // this.chatModel = OpenAiChatModel.builder().apiKey(apiKey).build();

        log.info("GmailIntentNode initialized - ready to analyze email intent");
    }

    @Override
    protected String getEventSubject() {
        return "email.received";
    }

    @Override
    protected String getSuccessEventSubject() {
        // Dynamically determined based on analysis result
        return "invoice.inquiry.detected";
    }

    @Override
    protected String getFailureEventSubject() {
        return "intent.analysis.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        String workflowId = (String) task.getPayload().get("workflow_id");
        log.info("Analyzing email intent for workflow: {}", workflowId);

        // 1. Read email from KV
        String emailKey = "workflows/" + workflowId + "/email";
        Optional<String> emailJson = context.getKeyValueStore().get(emailKey);

        if (emailJson.isEmpty()) {
            log.error("Email not found in KV: {}", emailKey);
            return TaskResult.failure("Email not found");
        }

        // 2. Parse email (simplified - would use Jackson in real impl)
        String emailContent = emailJson.get();
        log.info("Email content: {}", emailContent);

        // 3. TODO: Use LangChain4j to analyze intent
        // String prompt = buildIntentPrompt(emailContent);
        // String llmResponse = chatModel.generate(prompt);
        // boolean isInvoiceInquiry = parseIntentResponse(llmResponse);

        // 4. MOCK: Simulate LLM analysis
        boolean isInvoiceInquiry = simulateLLMAnalysis(emailContent);
        boolean hasAttachments = emailContent.contains("\"has_attachments\": true");

        // 5. Route based on analysis
        if (!isInvoiceInquiry) {
            log.info("Email is NOT an invoice inquiry - terminating workflow");
            publishEvent("email.not_invoice", workflowId);
            return TaskResult.success("Not an invoice inquiry");
        }

        if (hasAttachments) {
            log.info("Invoice inquiry WITH attachments detected");
            publishEvent("invoice.inquiry.with_attachment", workflowId);
        } else {
            log.info("Invoice inquiry WITHOUT attachments detected");
            publishEvent("invoice.inquiry.no_attachment", workflowId);
        }

        return TaskResult.success("Invoice inquiry detected");
    }

    /**
     * Mock LLM analysis - simulates intent classification.
     * TODO: Replace with real LangChain4j + OpenAI integration
     */
    private boolean simulateLLMAnalysis(String emailContent) {
        // MOCK: Simple keyword matching
        String lowerContent = emailContent.toLowerCase();
        boolean mentionsInvoice = lowerContent.contains("invoice") ||
                                   lowerContent.contains("payment") ||
                                   lowerContent.contains("paid");

        log.info("MOCK LLM Analysis: isInvoiceInquiry = {}", mentionsInvoice);
        return mentionsInvoice;
    }

    private void publishEvent(String subject, String workflowId) {
        Event event = Event.builder()
            .subject(subject)
            .putPayload("workflow_id", workflowId)
            .build();

        context.getEventBus().publish(event);
        log.info("Published {} event for workflow {}", subject, workflowId);
    }

    @Override
    public Duration getHeartbeatInterval() {
        return Duration.ofSeconds(10);
    }
}
